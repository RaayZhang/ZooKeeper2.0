/*
Copyright
All materials provided to the students as part of this course is the property of respective authors. Publishing them to third-party (including websites) is prohibited. Students may save it for their personal use, indefinitely, including personal cloud storage spaces. Further, no assessments published as part of this course may be shared with anyone else. Violators of this copyright infringement may face legal actions in addition to the University disciplinary proceedings.
©2022, Joseph D’Silva; ©2024/2026, Bettina Kemme; ©2025, Olivier Michaud
*/
import java.io.*;

import java.util.*;

// To get the name of the host.
import java.net.*;

//To get the process id.
import java.lang.management.*;

import org.apache.zookeeper.*;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.KeeperException.*;
import org.apache.zookeeper.data.Stat;
import java.util.concurrent.*;


public class DistProcess implements Watcher {   

    // Only one thread can read or write these data (lock not required)
    final Deque<String> pendingTasks = new ArrayDeque<>(); // task that waiting for a worker (old task first)
    final Set<String> knownTasks = new HashSet<>(); // tasks already seen
    final Set<String> knownWorkers = new HashSet<>(); // workers already seen
    final Deque<String> idleWorkers = new ArrayDeque<String>(); // free workers (track by manager)
    final Map<String, String> assignment = new HashMap<String, String>(); // busy worker -> task

    // task send from the zk event thread to the compute main thread
    // event thread: assigndTasks.add(task) => compute thread: executeTask(assignedTasks.take())
    final BlockingQueue<String> assignedTasks = new LinkedBlockingQueue<String>();

    static final String ROOT    = "/dist18";
    static final String MANAGER = ROOT + "/manager";
    static final String TASKS   = ROOT + "/tasks";
    static final String WORKERS = ROOT + "/workers";

    // data a free worker keeps in its znode.
    static final String IDLE = "idle";
    static final String INTERRUPTED = "interrupted"; // written by the worker whose task was interrupted at the end of time slice

    // Length of a time slice in milliseconds. Default 1000; can be changed without
    // recompiling by setting the environment variable TIMESLICE_MS (e.g. TIMESLICE_MS=500 ./runsrvr.sh).
    static final long TIME_SLICE_MS = readTimeSlice();

    static final String TASK_PREFIX = "task-"; // manager write this into a worker znode to assign it

    ZooKeeper zk;
    String zkServer, pinfo;
    boolean isManager=false;
    boolean initialized=false;

    // worker identity, filled in once the worker znode has been created.
    String myNode;  // full path, e.g. /dist18/workers/worker-0000000003
    String myName;  // just the name, e.g. worker-0000000003

    ScheduledExecutorService sliceTimer; // a timer thread
    final Object sliceLock = new Object(); // a lock share by compute thread and timer thread
    boolean computing = false;

    DistProcess(String zkhost)
    {
        zkServer=zkhost;
        pinfo = ManagementFactory.getRuntimeMXBean().getName();
        System.out.println("ZK Connection information : " + zkServer);
        System.out.println("Process information : " + pinfo);
    }

    // read the time slice length from the TIMESLICE_MS environment variable (default 1000 ms).
    static long readTimeSlice() {
        String s = System.getenv("TIMESLICE_MS");
        try { if(s != null) return Long.parseLong(s.trim()); }
        catch(NumberFormatException nfe) { System.out.println("DISTAPP : Ignoring invalid TIMESLICE_MS=" + s); }
        return 1000;
    }

    void startProcess() throws IOException, UnknownHostException, KeeperException, InterruptedException
    {
        zk = new ZooKeeper(zkServer, 10000, this); //connect to ZK.
    }

    void initialize()
    {
        try
        {
            runForManager(); // See if you can become the manager (no other manager exists)
            isManager=true;
            System.out.println("I will be functioning as manager");
            getTasks(); // Install monitoring on any new tasks that will be created.
            getWorkers(); // Install monitoring on any new workers that will join.
        }catch(NodeExistsException nee)
        {
            // someone else is already the manager, so we become a worker.
            isManager=false;
            System.out.println("I will be functioning as worker");
            registerAsWorker();
        }
        catch(UnknownHostException uhe)
        { System.out.println(uhe); }
        catch(KeeperException ke)
        { System.out.println(ke); }
        catch(InterruptedException ie)
        { System.out.println(ie); }
    }

// =============== Manager ===============

    // ------------ Tasks ---------------
    void getTasks()
    {
        // taskWatcher : when receive new tasks who should be notified
        // taskCallback : who should receive the new task list
        zk.getChildren(TASKS, tasksWatcher, taskCallback, null);
    }


    // when there is new task been created or deleted at /dist18/tasks, it will call getTasks()
    // A watch only fires once, so we call getTasks() again: it re-reads the list and re-installs the watch.
    final Watcher tasksWatcher = new Watcher() {
        public void process(WatchedEvent e) {
            if (e.getType() == Event.EventType.NodeChildrenChanged && TASKS.equals(e.getPath()))  getTasks();
        }
    };

    // receive the current list of task znodes
    final AsyncCallback.ChildrenCallback taskCallback = new AsyncCallback.ChildrenCallback() {
        public void processResult(int rc, String path, Object ctx, List<String> children) {
            // check if we could get the data
            if (KeeperException.Code.get(rc) != KeeperException.Code.OK) {
                System.out.println("MANAGER getChildren " + path + " failed : " + KeeperException.Code.get(rc));
                return;
            }
            // task names end with a seq number, so sort it will give us the submission order
            Collections.sort(children);
            // iterate through all the task if knownTask.add(t) return ture means that is new task
            for (String s : children) {
                if (knownTasks.add(s)) {
                    pendingTasks.addLast(s);
                    System.out.println("New task " + s + " queued (pending: " + pendingTasks + ")");
                }
            }

            knownTasks.retainAll(children); // only keep those data that still inside children (the task been removed at clientside)
            assignTasks(); // try to give the new task to an idle workers
        }
    };


    // --------- Workers -----------
    // same as tracking task

    // Ask for the list of worker znodes and set a watch on /dist18/workers.
    void getWorkers() {
        zk.getChildren(WORKERS, workersWatcher, workersCallback, null);
    }


    // Fires once when a worker znode is created or deleted under /dist18/workers.
    final Watcher workersWatcher = new Watcher() {
        public void process(WatchedEvent e)
        {
            if(e.getType() == Event.EventType.NodeChildrenChanged && WORKERS.equals(e.getPath()))
                getWorkers();
        }
    };

    // Receives the current list of worker znodes.
    final AsyncCallback.ChildrenCallback workersCallback = new AsyncCallback.ChildrenCallback() {
        public void processResult(int rc, String path, Object ctx, List<String> children) {
            if(KeeperException.Code.get(rc) != KeeperException.Code.OK) {
                System.out.println("getChildren " + path + " failed : " + KeeperException.Code.get(rc));
                return;
            }
            for(String w : children) {
                if(knownWorkers.add(w)) {  // a worker we have not seen before
                    System.out.println("New worker joined : " + w + " (workers: " + knownWorkers + ")");
                    watchWorker(w); // check the status of new worker and watch it since now
                }
            }
        }
    };


    // ----------- Worker status ---------
    // read the worker's znode and install a watch on it (no data assigned)
    // when worker's status changed we will be notified

    void watchWorker(String w) {
        zk.getData(WORKERS + "/" + w, workerStateWatcher, workerStateCallback, w);
    }

    // fires once when the data of a worker znode changes.
    final Watcher workerStateWatcher = new Watcher() {
        public void process(WatchedEvent e)
        {
            if(e.getType() == Event.EventType.NodeDataChanged)
                watchWorker(e.getPath().substring(WORKERS.length() + 1));   // path -> worker name
        }
    };

    final AsyncCallback.DataCallback workerStateCallback = new AsyncCallback.DataCallback() {
         public void processResult(int rc, String path, Object ctx, byte[] data, Stat stat) {
            String w = (String) ctx;
            if (KeeperException.Code.get(rc) != KeeperException.Code.OK) {
                System.out.println("getData " + path + " failed : " + KeeperException.Code.get(rc));
                return;
            }
            String state = new String(data);

            if (state.startsWith(TASK_PREFIX)) return; // this means it's busy (nothing to do)

            // else it's idle
            String task = assignment.remove(w);
            if (task != null) {
                // if assignment contain this worker -> means it just complete one task

                if (INTERRUPTED.equals(state)) {
                    // means the time slice over but task not finished
                    // at the task znode. put it at the end of queue so other tasks get a turn (no starving)
                    pendingTasks.addLast(task);
                    System.out.println( task + " interrupted (time slice over), task re-queued");
                } else {
                    System.out.println("Worker " + w + " completed " + task); 
                }
            } else if (idleWorkers.contains(w)) {
                return; // do nothing
            } else {
                // add it into idleWorkers queue and assign a task for it
                System.out.println("Worker " + w + " is idle");
            }
            idleWorkers.addLast(w);
            assignTasks();

         }
    };

    // Give the (oldest task that is still waiting) to idle workers. Called when a new task arrives
    // or a worker become idle
    // if no idle workers the tasks just stay in pendingTasks until one of events happens
    void assignTasks() {
        while(!idleWorkers.isEmpty() && !pendingTasks.isEmpty()) {
            String w = idleWorkers.pollFirst(); // take the worker that wait with the longest time
            String t = pendingTasks.pollFirst();  // take the task that is the oldest
            assignment.put(w, t);
            System.out.println("Assigning " + t + " to " + w);
            
            // write the task name into the worker's znode
            zk.setData(WORKERS + "/" + w, t.getBytes(), -1, assignCallback, w);
    
        }

        // after the iteration if there still have task
        if(!pendingTasks.isEmpty()) {
            System.out.println("No idle worker, waiting tasks : " + pendingTasks);
        }
    }

    final AsyncCallback.StatCallback assignCallback = new AsyncCallback.StatCallback() {
        public void processResult(int rc, String path, Object ctx, Stat stat)
        {
            if(KeeperException.Code.get(rc) != KeeperException.Code.OK)
                System.out.println("Assignment to " + ctx + " failed : " + KeeperException.Code.get(rc));
        }
    };




    // Try to become the manager.
    void runForManager() throws UnknownHostException, KeeperException, InterruptedException {
        //Try to create an ephemeral node to be the manager, put the hostname and pid of this process as the data.
        // This is an example of Synchronous API invocation as the function waits for the execution and no callback is involved..
        zk.create(MANAGER, pinfo.getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
    }

    // ================ Workers ==================
    
    // EPHEMERAL -> the znode disappears automatically when this process ends (no cleanup).
    // SEQUENTIAL -> ZK appends a unique, increasing number, so every worker gets a unique name.
    // Asynchronous create: we are called from the ZK event thread (via process -> initialize),
    // so we do not block it; the result arrives in workerCreateCallback.
    void registerAsWorker(){   
        // each worker has their own timer thread
        sliceTimer = Executors.newSingleThreadScheduledExecutor(); 
        // it's sequential, zk will concatenate sequence number.
        // data is "idle" (new worker should be idle)
        // zk.create is async (as initialize() call at process(), and it can't block this thread)
        zk.create(WORKERS + "/worker-", IDLE.getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL, workerCreateCallback, null);
    }

    // called by the ZK library when the worker znode has been created
    final AsyncCallback.StringCallback workerCreateCallback = new AsyncCallback.StringCallback() {
        public void processResult(int rc, String path, Object ctx, String name)
        {   
            // check if that create successfully
            if(KeeperException.Code.get(rc) != KeeperException.Code.OK)
            {
                System.out.println("WORKER Registration failed : " + KeeperException.Code.get(rc));
                return;
            }
            myNode = name; // real path, including the sequence number
            myName = name.substring(WORKERS.length() + 1);  // remove "/dist18/workers/"
            System.out.println("worker: " + myName + " Registered as " + myNode + ", state " + IDLE);
            watchMyNode(); // read own data and setup a watch
        }
    };

    void watchMyNode(){
        zk.getData(myNode, myNodeWatcher, myNodeCallback, null);
    }

    // fires once when the data of our own znode changes.
    final Watcher myNodeWatcher = new Watcher() {
        public void process(WatchedEvent e)
        {
            if(e.getType() == Event.EventType.NodeDataChanged)
                watchMyNode();
        }
    };

     final AsyncCallback.DataCallback myNodeCallback = new AsyncCallback.DataCallback() {
        public void processResult(int rc, String path, Object ctx, byte[] data, Stat stat)
        {
            if(KeeperException.Code.get(rc) != KeeperException.Code.OK)
            {
                System.out.println("[worker " + myName + "] getData failed : " + KeeperException.Code.get(rc));
                return;
            }
            String state = new String(data); // task name
            // "idle"/"interrupted" is our own write coming back; only a task name is an assignment.
            if(state.startsWith(TASK_PREFIX))
            {
                System.out.println("[worker " + myName + "] Assigned " + state);
                assignedTasks.add(state);   // hand it to the compute thread; never compute in a callback
            }
        }
    };

    // compute thread (the main thread). Takes assigned tasks one at a time
    // take() blocks until a task arrives.
    void runComputeLoop() throws InterruptedException {
        while (true) {
            executeTask(assignedTasks.take());
        }
    }


    void executeTask(String task) {
        String taskPath = TASKS + "/" + task;
        try {
            byte[] taskSerial = zk.getData(taskPath, false, null); // read the data at the task path
            DistTask dt = (DistTask) deserialize(taskSerial); // convert into a task obj
            System.out.println("[worker " + myName + "] running " + task + " for up to " + TIME_SLICE_MS + " ms");
            boolean completed = computeForOneSlice(dt);

            taskSerial = serialize(dt);

            if (completed) {
                 // serialize the result and create a znode to store the result
                zk.create(taskPath + "/result", taskSerial, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT); // client is watching for this node
                System.out.println("[worker " + myName + "] completed " + task + ", result stored");
                setMyState(IDLE);   // tell the manager we are free again
            }   else {
                zk.setData(taskPath, taskSerial, -1); // save the half done task in the task znode so any worker can continue it
                System.out.println("[worker " + myName + "] time slice over for " + task + ", state saved to " + taskPath);
                setMyState(INTERRUPTED); // tell the manager we are free and the task needs rescheduling
            } 
        } catch (Exception e) {
            System.out.println("[worker " + myName + "] has error while executing " + task);
	    e.printStackTrace();
            try {setMyState(IDLE);} // avoid the worker stuck at the busy state
                catch(Exception e2) { 
                    System.out.println(e2); 
                }
            }
    }


    // retun true of task finished, false if it was interrupted
    boolean computeForOneSlice(DistTask dt) {
        final Thread computeThread = Thread.currentThread();   // the thread that will run compute()
        synchronized(sliceLock) { computing = true; }

        // Ask the timer thread to interrupt us after TIME_SLICE_MS, but only if still computing.
        ScheduledFuture<?> alarm = sliceTimer.schedule(new Runnable() {
            public void run()
            {
                synchronized(sliceLock)
                {
                    if(computing)
                    {
                        System.out.println("[worker " + myName + "] Time slice expired, interrupting the task");
                        computeThread.interrupt();
                    }
                }
            }
        }, TIME_SLICE_MS, TimeUnit.MILLISECONDS);

        boolean completed;
        try
        {
            dt.compute(); // MCPi checks Thread.interrupted() in its loop
            completed = true;  // finished within the slice
        } catch (InterruptedException e) {
            completed = false; // interrupted
        }

        synchronized(sliceLock) { computing = false; }   // from now on the timer can no longer interrupt us
        alarm.cancel(false);       // finished early: the timer does not need to fire
        Thread.interrupted();
        return completed;
    
    }

    // write our state into our own node
    void setMyState(String s) throws KeeperException, InterruptedException {
        zk.setData(myNode, s.getBytes(), -1);
        System.out.println("[worker " + myName + "] has state : " + s);
    }

    // ============== Helper functions ================
    
    // from bytes to task object
     static Object deserialize(byte[] b) throws IOException, ClassNotFoundException
    {
        ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(b));
        return in.readObject();
    }

    // from task object to byte (store in znode later)
    static byte[] serialize(Object o) throws IOException
    {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(bos);
        oos.writeObject(o); oos.flush();
        return bos.toByteArray();
    }



    public void process(WatchedEvent e) {
        //Get watcher notifications.

        //!! IMPORTANT !!
        // Do not perform any time consuming/waiting steps here
        //	including in other functions called from here.
        // 	Your will be essentially holding up ZK client library
        //	thread and you will not get other notifications.
        //	Instead include another thread in your program logic that
        //   does the time consuming "work" and notify that thread from here.

        System.out.println("Event received : " + e);

        if(e.getType() == Watcher.Event.EventType.None) // This seems to be the event type associated with connections.
        {
            // Once we are connected, do our intialization stuff.
            if(e.getPath() == null && e.getState() ==  Watcher.Event.KeeperState.SyncConnected && initialized == false)
            {
                initialize();
                initialized = true;
            }
        }

    }

    

    public static void main(String args[]) throws Exception {
        //Create a new process
        //Read the ZooKeeper ensemble information from the environment variable.
        DistProcess dt = new DistProcess(System.getenv("ZKSERVER"));
        dt.startProcess();

        // disappears right away instead of after the 10 s session timeout.
        Runtime.getRuntime().addShutdownHook(new Thread() {
            public void run()
            {
                try {dt.zk.close(); } catch(InterruptedException ie) {}
                System.out.println("DISTAPP : ZK session closed, exiting");
            }
        });

        // for a worker the compute thread execute the task assigned
        // manager never get a task here so it just wait
        dt.runComputeLoop();
    }

}
