package tasks;

import tasks.http.ApiServer;

/**
 * Monitor-only server for the dashboard. Submits no jobs of its own — your
 * program drives the scheduler via the {@link Scheduler} API and this server
 * just exposes live stats, the dead-letter queue and replay.
 *
 *   run-monitor.bat   ->   http://localhost:8090
 */
public final class MonitorServer {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 8090;
        int workers = args.length > 1 ? Integer.parseInt(args[1]) : 4;

        Scheduler scheduler = new Scheduler(workers);
        ApiServer api = new ApiServer(scheduler, port);

        System.out.println("Scheduler monitor running (" + workers + " workers).");
        System.out.println("  Dashboard : http://localhost:" + api.port());
        System.out.println("  API stats : http://localhost:" + api.port() + "/api/stats");
        System.out.println("  Ctrl-C to stop");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            scheduler.shutdown();
            api.close();
            System.out.println("Shutting down. Remaining dead letters: " + scheduler.deadLetters().size());
        }));

        Thread.sleep(Long.MAX_VALUE);
    }
}