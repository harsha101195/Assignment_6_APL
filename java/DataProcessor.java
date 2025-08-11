import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

class Task {
    private final int id;
    private final String payload;

    public Task(int id, String payload) {
        this.id = id;
        this.payload = payload;
    }
    public int getId() { return id; }
    public String getPayload() { return payload; }
}

class SharedQueue {
    private final BlockingQueue<Task> queue;
    public SharedQueue(int capacity) {
        this.queue = new LinkedBlockingQueue<>(capacity);
    }
    public void addTask(Task t) throws InterruptedException {
        queue.put(t); // blocks if full
    }
    public Task getTask() throws InterruptedException {
        return queue.take(); // blocks if empty
    }
    public void addPoisonPill(int workers) throws InterruptedException {
        for (int i = 0; i < workers; i++) {
            queue.put(new Task(-1, "POISON"));
        }
    }
}

class Worker implements Runnable {
    private static final Logger logger = Logger.getLogger(Worker.class.getName());
    private final int workerId;
    private final SharedQueue sharedQueue;
    private final List<String> sharedResults;
    private final Random rand = new Random();

    public Worker(int workerId, SharedQueue sharedQueue, List<String> sharedResults) {
        this.workerId = workerId;
        this.sharedQueue = sharedQueue;
        this.sharedResults = sharedResults;
    }

    @Override
    public void run() {
        logger.info(() -> "Worker " + workerId + " started at " + LocalDateTime.now());
        try {
            while (true) {
                Task t = sharedQueue.getTask();
                if (t.getId() == -1) {
                    logger.info(() -> "Worker " + workerId + " received poison pill and is exiting.");
                    break;
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(100 + rand.nextInt(300));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    logger.log(Level.WARNING, "Worker " + workerId + " interrupted during sleep", ie);
                    break;
                }
                String result = "Worker " + workerId + " processed Task#" + t.getId() +
                        " payload=\"" + t.getPayload() + "\" -> \"" + new StringBuilder(t.getPayload()).reverse() + "\"";
                synchronized (sharedResults) {
                    sharedResults.add(result);
                }
                logger.info(() -> "Worker " + workerId + " completed Task#" + t.getId());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.log(Level.SEVERE, "Worker " + workerId + " interrupted while waiting for tasks", e);
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Worker " + workerId + " encountered an error", e);
        } finally {
            logger.info(() -> "Worker " + workerId + " terminated at " + LocalDateTime.now());
        }
    }
}

public class DataProcessor {
    private static final Logger logger = Logger.getLogger(DataProcessor.class.getName());

    public static void main(String[] args) {
        final int NUM_TASKS = 30;
        final int NUM_WORKERS = 4;
        final SharedQueue queue = new SharedQueue(20);
        final List<String> results = Collections.synchronizedList(new ArrayList<>());

        try {
            for (int i = 1; i <= NUM_TASKS; i++) {
                queue.addTask(new Task(i, "payload_" + i));
            }
            queue.addPoisonPill(NUM_WORKERS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.log(Level.SEVERE, "Interrupted while enqueuing tasks", e);
            return;
        }

        ExecutorService executor = Executors.newFixedThreadPool(NUM_WORKERS);
        for (int w = 1; w <= NUM_WORKERS; w++) {
            executor.submit(new Worker(w, queue, results));
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                logger.warning("Forcing shutdown due to timeout.");
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }

        try (BufferedWriter writer = new BufferedWriter(new FileWriter("java_output.txt", false))) {
            synchronized (results) {
                for (String line : results) {
                    writer.write(line);
                    writer.newLine();
                }
            }
            logger.info("Results written to java_output.txt");
        } catch (IOException ioe) {
            logger.log(Level.SEVERE, "Failed writing results file", ioe);
        }
    }
}
