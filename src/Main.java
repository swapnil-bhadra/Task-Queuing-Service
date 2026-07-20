import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import java.time.*;
import java.util.stream.*;


public class Main {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("Distributed Tasks hANDLER");
        //task queue for simulating building a task
        TaskQueue queue = new TaskQueue.Builder()
            .workers(5)
            .maxRetries(3)
            .rateLimit("email", 2)        // 2 email tasks/sec
            .rateLimit("payment", 1)      // 1 payment task/sec
            .rateLimit("notification",3)
            .build();

        queue.start();

        // Register handlers
        queue.register("email",   task -> {
            System.out.println("  Sending email to: " + task.payload().get("to"));
            Thread.sleep(300);
            if (Math.random() < 0.2) throw new RuntimeException("SMTP timeout");
        });
        queue.register("payment", task -> {
            System.out.println("  Processing payment: $" + task.payload().get("amount"));
            Thread.sleep(500);
        });
        queue.register("report",  task -> {
            System.out.println("  Generating report: " + task.payload().get("type"));
            Thread.sleep(800);
        });
        queue.register("notify",  task -> {
            System.out.println("  Push notification: " + task.payload().get("msg"));
            Thread.sleep(100);
        });
        queue.register("notifications",  task -> {
            System.out.println("  Alert notification: " + task.payload().get("msg"));
            Thread.sleep(100);
        });

        // Enqueue tasks
        System.out.println("▸ Enqueuing tasks...\n");
        //assigning priority so it becomes like HHLLMMM
        queue.enqueue(Task.create("email",   Priority.HIGH,   Map.of("to", "ceo@company.com",    "subject", "Alert")));
        queue.enqueue(Task.create("payment", Priority.HIGH,   Map.of("amount", "9999.99",         "user", "usr_001")));
        queue.enqueue(Task.create("email",   Priority.MEDIUM, Map.of("to", "user@example.com",   "subject", "Welcome")));
        queue.enqueue(Task.create("report",  Priority.LOW,    Map.of("type", "monthly_sales")));
        queue.enqueue(Task.create("notify",  Priority.MEDIUM, Map.of("msg",  "Your order shipped")));
        queue.enqueue(Task.create("email",   Priority.LOW,    Map.of("to", "newsletter@list.com","subject","Newsletter")));
        queue.enqueue(Task.create("payment", Priority.HIGH,   Map.of("amount", "49.99",           "user", "usr_002")));
        queue.enqueue(Task.create("notify",  Priority.HIGH,   Map.of("msg",  "Security alert!")));
        queue.enqueue(Task.create("notifications",  Priority.LOW,   Map.of("msg",  "New shopping offers!")));
        // Duplicate task — should be deduplicated
        String dupId = "dup-task-001";
        queue.enqueue(Task.create(dupId, "email", Priority.LOW, Map.of("to","dup@test.com")));
        queue.enqueue(Task.create(dupId, "email", Priority.LOW, Map.of("to","dup@test.com")));

        // Wait and show metrics
        Thread.sleep(8000);
        System.out.println("\n" + queue.getMetrics());

        // Schedule a delayed task
        queue.scheduleDelayed(
            Task.create("report", Priority.LOW, Map.of("type", "weekly_summary")),
            2, TimeUnit.SECONDS
        );

        Thread.sleep(5000);
        queue.shutdown();
        System.out.println("\n✔ Queue shutdown complete");
        System.out.println(queue.getMetrics());
    }
}

//class of each task
class Task implements Comparable<Task> {
    private final String              id;
    private final String              type;
    private final Priority            priority;
    private final Map<String,String>  payload;
    private final Instant             createdAt;
    private       int                 attempts;
    private       Instant             nextRetryAt;
    private       TaskStatus          status;

    enum TaskStatus { PENDING, RUNNING, DONE, FAILED, DEAD }

    private Task(String id, String type, Priority p, Map<String,String> payload) {
        this.id          = id;
        this.type        = type;
        this.priority    = p;
        this.payload     = Collections.unmodifiableMap(payload);
        this.createdAt   = Instant.now();
        this.nextRetryAt = Instant.now();
        this.status      = TaskStatus.PENDING;
    }

    static Task create(String type, Priority p, Map<String,String> payload) {
        return new Task(UUID.randomUUID().toString(), type, p, payload);
    }
    static Task create(String id, String type, Priority p, Map<String,String> payload) {
        return new Task(id, type, p, payload);
    }

    String              id()          { return id; }
    String              type()        { return type; }
    Priority            priority()    { return priority; }
    Map<String,String>  payload()     { return payload; }
    int                 attempts()    { return attempts; }
    TaskStatus          status()      { return status; }
    Instant             createdAt()   { return createdAt; }

    void incrementAttempts()          { attempts++; }
    void setStatus(TaskStatus s)      { status = s; }
    void scheduleRetry(int maxRetries) {
        long backoffMs = (long) Math.pow(2, attempts) * 1000L; // exponential backoff
        nextRetryAt = Instant.now().plusMillis(backoffMs);
    }
    boolean isReadyToRetry()          { return Instant.now().isAfter(nextRetryAt); }

    @Override
    public int compareTo(Task other) {
        return other.priority.ordinal() - this.priority.ordinal(); // higher priority first
    }

    @Override public String toString() {
        return String.format("Task{id=%s, type=%s, priority=%s, attempts=%d}",
                             id.substring(0, 8), type, priority, attempts);
    }
}

enum Priority { LOW, MEDIUM, HIGH }


class TaskQueue {
    private final PriorityBlockingQueue<Task>        queue;
    private final Queue<Task>                        deadLetterQueue;
    private final Set<String>                        dedupeSet;
    private final Map<String,Consumer<Task>>         handlers;
    private final Map<String,RateLimiter>            rateLimiters;
    private final ExecutorService                    workerPool;
    private final ScheduledExecutorService           scheduler;
    private final Metrics                            metrics;
    private final int                                maxRetries;
    private volatile boolean                         running;

    private TaskQueue(Builder b) {
        this.queue           = new PriorityBlockingQueue<>();
        this.deadLetterQueue = new ConcurrentLinkedQueue<>();
        this.dedupeSet       = ConcurrentHashMap.newKeySet();
        this.handlers        = new ConcurrentHashMap<>();
        this.rateLimiters    = new ConcurrentHashMap<>(b.rateLimits);
        this.workerPool      = Executors.newFixedThreadPool(b.workers);
        this.scheduler       = Executors.newScheduledThreadPool(2);
        this.metrics         = new Metrics();
        this.maxRetries      = b.maxRetries;
    }

    void start() {
        running = true;
        int workers = ((ThreadPoolExecutor) workerPool).getCorePoolSize();
        for (int i = 0; i < workers; i++) {
            final int workerId = i + 1;
            workerPool.submit(() -> workerLoop(workerId));
        }
        // Retry loop — checks for tasks ready to retry
        scheduler.scheduleAtFixedRate(this::processRetries, 1, 1, TimeUnit.SECONDS);
        System.out.println("▸ Queue started with " + workers + " workers");
    }

    void register(String type, TaskHandler handler) {
        handlers.put(type, task -> {
            try { handler.handle(task); }
            catch (Exception e) { throw new RuntimeException(e); }
        });
    }

    boolean enqueue(Task task) {
        if (!dedupeSet.add(task.id())) {
            System.out.println("  ⚠ Duplicate task ignored: " + task.id().substring(0, 8));
            metrics.duplicates.incrementAndGet();
            return false;
        }
        queue.offer(task);
        metrics.enqueued.incrementAndGet();
        System.out.printf("[QUEUE] Enqueued %s (depth=%d)%n", task, queue.size());
        return true;
    }

    void scheduleDelayed(Task task, long delay, TimeUnit unit) {
        System.out.printf("[QUEUE] Scheduled %s with delay %d%s%n", task, delay, unit);
        scheduler.schedule(() -> enqueue(task), delay, unit);
    }
//using rate limiting
    private void workerLoop(int workerId) {
        System.out.printf("[WORKER-%d] Started%n", workerId);
        while (running || !queue.isEmpty()) {
            try {
                Task task = queue.poll(500, TimeUnit.MILLISECONDS);
                if (task == null) continue;

                // Rate limiting check
                RateLimiter limiter = rateLimiters.get(task.type());
                if (limiter != null && !limiter.tryAcquire()) {
                    queue.offer(task); // Put back
                    Thread.sleep(100);
                    continue;
                }

                execute(task, workerId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        System.out.printf("[WORKER-%d] Stopped%n", workerId);
    }

    private void execute(Task task, int workerId) {
        Consumer<Task> handler = handlers.get(task.type());
        if (handler == null) {
            System.out.printf("[WORKER-%d] No handler for type: %s%n", workerId, task.type());
            return;
        }
//using exponential backoffs
        task.incrementAttempts();
        task.setStatus(Task.TaskStatus.RUNNING);
        metrics.running.incrementAndGet();

        long start = System.currentTimeMillis();
        System.out.printf("[WORKER-%d] Running %s (attempt %d)%n",
                          workerId, task, task.attempts());
        try {
            handler.accept(task);
            long elapsed = System.currentTimeMillis() - start;
            task.setStatus(Task.TaskStatus.DONE);
            metrics.completed.incrementAndGet();
            metrics.running.decrementAndGet();
            metrics.recordLatency(elapsed);
            System.out.printf("[WORKER-%d] ✔ Completed %s in %dms%n", workerId, task, elapsed);

        } catch (Exception e) {
            metrics.running.decrementAndGet();
            metrics.failed.incrementAndGet();
            System.out.printf("[WORKER-%d] ✗ Failed %s: %s%n", workerId, task, e.getMessage());

            if (task.attempts() < maxRetries) {
                task.setStatus(Task.TaskStatus.PENDING);
                task.scheduleRetry(maxRetries);
                queue.offer(task);
                System.out.printf("[WORKER-%d] ↩ Scheduled retry #%d for %s%n",
                                  workerId, task.attempts(), task);
            } else {
                task.setStatus(Task.TaskStatus.DEAD);
                deadLetterQueue.offer(task);
                metrics.deadLettered.incrementAndGet();
                System.out.printf("[WORKER-%d] 💀 Dead-lettered %s after %d attempts%n",
                                  workerId, task, task.attempts());
            }
        }
    }

    private void processRetries() {
        // Tasks are re-queued directly in execute() with delay via nextRetryAt
    }

    void shutdown() throws InterruptedException {
        running = false;
        workerPool.shutdown();
        workerPool.awaitTermination(10, TimeUnit.SECONDS);
        scheduler.shutdown();
    }

    String getMetrics() {
        return metrics.report(queue.size(), deadLetterQueue.size());
    }


    static class Builder {
        int workers = 4, maxRetries = 3;
        Map<String, RateLimiter> rateLimits = new HashMap<>();

        Builder workers(int n)                         { this.workers = n; return this; }
        Builder maxRetries(int n)                      { this.maxRetries = n; return this; }
        Builder rateLimit(String type, int perSec)     { rateLimits.put(type, new RateLimiter(perSec)); return this; }
        TaskQueue build()                              { return new TaskQueue(this); }
    }
}

//USING TOKEN BUCKET
class RateLimiter {
    private final int      tokensPerSec;
    private double         tokens;
    private long           lastRefill;

    RateLimiter(int tokensPerSec) {
        this.tokensPerSec = tokensPerSec;
        this.tokens       = tokensPerSec;
        this.lastRefill   = System.currentTimeMillis();
    }

    synchronized boolean tryAcquire() {
        refill();
        if (tokens >= 1.0) { tokens -= 1.0; return true; }
        return false;
    }

    private void refill() {
        long now     = System.currentTimeMillis();
        double delta = (now - lastRefill) / 1000.0;
        tokens       = Math.min(tokensPerSec, tokens + delta * tokensPerSec);
        lastRefill   = now;
    }
}

//metrics for readibility
class Metrics {
    AtomicLong enqueued    = new AtomicLong();
    AtomicLong completed   = new AtomicLong();
    AtomicLong failed      = new AtomicLong();
    AtomicLong deadLettered= new AtomicLong();
    AtomicLong running     = new AtomicLong();
    AtomicLong duplicates  = new AtomicLong();
    private final List<Long> latencies = new CopyOnWriteArrayList<>();

    void recordLatency(long ms) { latencies.add(ms); }

    String report(int queueDepth, int dlqSize) {
        double avg = latencies.stream().mapToLong(l -> l).average().orElse(0);
        long p99   = latencies.stream().mapToLong(l -> l).sorted()
                             .skip(Math.max(0, (long)(latencies.size() * 0.99))).findFirst().orElse(0);

        return String.format("""
            ╔══════════════ QUEUE METRICS ══════════════╗
            ║ Enqueued:     %6d                       ║
            ║ Completed:    %6d                       ║
            ║ Failed:       %6d                       ║
            ║ Dead Letter:  %6d                       ║
            ║ Duplicates:   %6d                       ║
            ║ Queue Depth:  %6d                       ║
            ║ DLQ Size:     %6d                       ║
            ║ Avg Latency:  %6.0fms                    ║
            ║ P99 Latency:  %6dms                    ║
            ╚═══════════════════════════════════════════╝""",
            enqueued.get(), completed.get(), failed.get(),
            deadLettered.get(), duplicates.get(),
            queueDepth, dlqSize, avg, p99);
    }
}

@FunctionalInterface
interface TaskHandler { void handle(Task task) throws Exception; }