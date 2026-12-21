package adb_homework_4;

import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 
 * @author Martin Schaeler martin.schaeler@kit.edu
 * 
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
# THE SOFTWARE.
*/

public class LockingTable {
	/** Number of Writer tasks updating the DB concurrently. */
	static int numTasks			= 10;
	/** Number of update statements per tasks. */
	static int numQueriesPerTask 	= 100;
	/**
	 * These are the transactions issuing only write locks.
	 */
	final Writer[] myWriter;
	static final int THOUSAND = 1000;
	/** Parameter scaling the write cost in update()*/
	static final long ADDITIONAL_WRITE_COST = 10;
	
	Random rand = new Random(123456);
	int numTuples = 5*THOUSAND*THOUSAND;
	/** maximum value of data_value attribute*/
	double maxValue = 50.0f;
	/**
	 * Counts the number of finished tasks. Needs to be atomic, since multiple tasks may write to it concurrently..
	 */
	AtomicInteger tasksFinished;
	public static final int NOT_MODIFIED = -1;
	
	/** Shall we start the reader task?*/
	boolean runReader = true;
	/** Shall we start the writer task?*/
	boolean runWriter = true;
	
	/******************* Begin Table and pseudo schema ********************/
	/**
	 * tableData[tid] gives me the tid'th tuple.
	 * Each tuple has three attributes. You can access them via:  table_data[tid][data_id] etc.
	 */
	private double[][] tableData;
	/**  Attribute offset of DATA_ID in tuple, i.e., use tuple[DATA_ID]	 */
	static final int DATA_ID 		= 0;
	/**  Attribute offset of DATA_VALUE in tuple, i.e., use tuple[DATA_VALUE]	 */
	static final int DATA_VALUE 	= 1;
	/**  Attribute offset of MODIFIED_BY in tuple, i.e., use tuple[MODIFIED_BY]	 */
	static final int MODIFIED_BY 	= 2;
	
	/******************* Begin SQL isolation levels ********************/
	
	/** Definition according to SQL standard: No Islation */
	static final int READ_UN_COMMITED	= 0;
	/** Definition according to SQL standard:  Nonrepeatable reads and phantom reads possible*/
	static final int READ_COMMITED	 	= READ_UN_COMMITED+1;
	/** Definition according to SQL standard phantom reads possible*/
	static final int REPEATABLE_READ	= READ_COMMITED+1;
	/** enforce serial execution: no anomaly possible */
	static final int USE_TABLE_LOCKS 	= REPEATABLE_READ+1;

	final int isolationLevel;
	static final String[] LOCK_LEVEL_NAMES = {"READ_UN_COMMITED",  "READ_COMMITED" , "REPEATABLE_READ" , "SERIAL"};
	//static final long ADDTIONAL_QUERY_COST = 1;//For Thread.sleep()
	
	/******************* Begin locking stuff ********************/
	
	/** Read/Write lock for each tuple. Use functions getReadLock(), getWriteLock, releaseReadLock, releaseWriteLock */
	private final Semaphore rowLocks[];
	/** Table lock for serial execution. */
	private final Semaphore table_lock = new Semaphore(1, true);//only one Table can access, FIFO guarantee.
	long TIME_OUT = 5;//seconds

	public enum Strategy { BASELINE, OLDER_FIRST, YOUNGER_FIRST }
	final Strategy strategy;
	private final Transaction[] readOwner, writeOwner;
	private final int[] lockWaiters;
	private long nextTimestamp = 0;
	private int wounds = 0;
	private long writerStart;
	Reader reader;

	public LockingTable(final int isolation_level){
		this(isolation_level, Strategy.BASELINE, 5*THOUSAND*THOUSAND);
	}

	public boolean tryGetWriteLock(int tid, Transaction t) {
		if (rowLocks[tid].tryAcquire(numTasks)) {
			t.writeLockGranted(tid);
			return true;
		}

		return false;
	}

	public LockingTable(final int isolation_level, Strategy strategy, int rows){
		if(numTasks < 1 || numQueriesPerTask < 1 || numQueriesPerTask > rows)
			throw new IllegalArgumentException("Invalid workload");
		if(strategy != Strategy.BASELINE && isolation_level != READ_COMMITED && isolation_level != REPEATABLE_READ)
			throw new IllegalArgumentException("Timestamp protocol requires row locks");
		this.numTuples = rows;
		this.strategy = strategy;
		this.readOwner = strategy == Strategy.BASELINE ? null : new Transaction[rows];
		this.writeOwner = strategy == Strategy.BASELINE ? null : new Transaction[rows];
		this.lockWaiters = strategy == Strategy.BASELINE ? null : new int[rows];

		System.out.println("Creating Table with isolation level "+LOCK_LEVEL_NAMES[isolation_level] +" with "+numTuples+" tuples");
		this.isolationLevel = isolation_level;
		this.tasksFinished 	= new AtomicInteger(0);
		this.myWriter 		= new Writer[numTasks];
		
		this.tableData 		= new double[numTuples][3];	//three attributes
		this.rowLocks 		= new Semaphore[numTuples];	//one for each tuple
		
		System.out.print("Creating DB ");
		//insert data and prepare locks
		for(int i=0;i<numTuples;i++){
			this.tableData[i][DATA_ID] 		= i;							//set key 
			this.tableData[i][DATA_VALUE] 	= rand.nextDouble()*maxValue;	//some value
			this.tableData[i][MODIFIED_BY] 	= NOT_MODIFIED;					//no one modified me
			
			//also create locking stuff
			this.rowLocks[i] = new Semaphore(numTasks, true);//they all can read concurrently requiring one permit. A write, however, requires *all* permits.
		}
		System.out.println("[DONE]");
	}
	
	void startWriters(ThreadPoolExecutor executor) {
		//create them
		for(int i=0;i<numTasks;i++) {
			if(myWriter[i] == null) myWriter[i] = new Writer(i, this);
		}
	
		//start them
		for(Writer task : myWriter) {
			System.out.println("Starting "+task);
			executor.execute((Runnable) task);
		}
		executor.shutdown();
	}
	
	/**
	 * Call this to start the experiment.
	 */
	public void run() {		
		if(runReader==false) {
			System.out.println("Not running reader");
		}
		if(runWriter==false) {
			System.out.println("Not running writers");
		}		
		//Execute tasks
		ThreadPoolExecutor executor =
				  (ThreadPoolExecutor) Executors.newFixedThreadPool(numTasks + (runReader ? 1 : 0));

		for(int i=0;i<numTasks;i++) if(myWriter[i] == null) myWriter[i] = new Writer(i, this);
		writerStart = System.nanoTime();
		if(runReader && runWriter) {
			reader = new Reader(this);
			executor.execute(reader);
		}
		
		if(runWriter) {
			startWriters(executor);
		}else executor.shutdown();
		
		double start, stop;
		start = System.currentTimeMillis();
		
		//wait for the tasks to finish
		while(!executor.isTerminated()) {
			try {
				Thread.sleep(100);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}
		stop = System.currentTimeMillis();
		System.out.println("[DONE] Task execution after roughly "+(stop-start)+" ms finished: "+tasksFinished+" of "+numTasks);
		System.out.println("WOUNDS=" + wounds);
		if(strategy != Strategy.BASELINE) System.out.println("LOCKS_CLEAN=" + locksClean());
	}
	
	public static void main(String[] args){
		//Config the infrastructure
		int isolation_level;
		//isolation_level = USE_TABLE_LOCKS;
		isolation_level = REPEATABLE_READ;
		//isolation_level = READ_COMMITED;
		//isolation_level = READ_UN_COMMITED;
		LockingTable.numTasks = 10;// On my machine 10 tasks is enough plenty of deadlocks for REPEATABLE_READ isolation level. XXX-set it before creating LockingTable
		
		//Create DB
		if(args.length > 0) isolation_level = Integer.parseInt(args[0]);
		Strategy strategy = Strategy.BASELINE;
		if(args.length > 2) numTasks = Integer.parseInt(args[2]);
		if(args.length > 3) numQueriesPerTask = Integer.parseInt(args[3]);
		int rows = args.length > 4 ? Integer.parseInt(args[4]) : 5*THOUSAND*THOUSAND;
		LockingTable b = new LockingTable(isolation_level, strategy, rows);
		if(args.length > 5) b.runReader = Boolean.parseBoolean(args[5]);

		//Parameters relevant for experimentation
		//b.run_reader = false;//set it to true if you want only writers to start.
		b.run();
	}

	/**
	 * Only for reading. Do not modify the tuple. 
	 * It will be visible in the table without any isolation level guarantees. 
	 * For writing to a tuple call update();
	 * @param tid
	 * @return
	 */
	public double[] getTuple(final int tid) {
		return this.tableData[tid];
	}

	/**
	 * Use this method to update a tuple. It sleeps after the actual write to emulate that writing usually is costly.
	 * @param tid
	 * @param task
	 * @param new_value
	 * @return before image of the modified tuple
	 */
	public double[] update(final int tid, final int task, final double new_value) {
		double[] tuple = this.tableData[tid];
		double[] beforeImage = new double[tuple.length]; 
		System.arraycopy(tuple, 0, beforeImage, 0, tuple.length);//copy tuple into beforeImage
		tuple[MODIFIED_BY] = task;
		tuple[DATA_VALUE]  = new_value;
		try {
			Thread.sleep(ADDITIONAL_WRITE_COST);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		return beforeImage;
	}
	
	/**
	 * Call this in rollback to restore the old values of a tuple. 
	 * Note, we assume that you hold a write lock on this tuple, or no locking is required. 
	 * @param beforeImage
	 * @param tid
	 */
	public void restoreOldTupleValues(double[] beforeImage, int tid) {
		double[] tuple = this.tableData[tid];
		System.arraycopy(beforeImage, 0, tuple, 0, tuple.length);//copy beforeImage into tuple
	}
	
	/**
	 * Exclusively lock the table. Do not forget to release this lock. There is no check for row locks. So, do not mix the isolation levels.
	 */
	public void getTableLock() {
		this.table_lock.acquireUninterruptibly();
	}
	
	public void releaseTableLock() {
		this.table_lock.release();
	}
	
	/**
	 * Get a non exclusive lock on this tuple. It uses one permit of the Semaphore. 
	 * The calling Thread notifies you every TIME_OUT seconds when it is still waiting.
	 * @param tid
	 */
	public void getReadLock(final int tid, Transaction t){
		if(strategy != Strategy.BASELINE) {
			getTimestampLock(tid, t, false);
			return;
		}
		//try as long as we get this permit nd report every time_out second that I am still waiting
		try {
			while(!this.rowLocks[tid].tryAcquire(TIME_OUT, java.util.concurrent.TimeUnit.SECONDS)) {
				System.out.println(t.toString()+" Waiting for read lock of tuple "+tid+ " Deadlock?");
			}
			t.readLockGranted(tid);
		} catch (InterruptedException e) {
//			if(strategy != Strategy.BASELINE) {
//				getTimestampLock(tid, t, false);
//				return;
//			}
			Thread.currentThread().interrupt();
			throw new Transaction.AbortException();
		}
	}
	
	/**
	 * Get an exclusive lock, by using all permits.
	 * The calling Thread notifies you every TIME_OUT seconds when it is still waiting.
	 * @param tid
	 */
	public void getWriteLock(final int tid,  Transaction t){
		if(strategy != Strategy.BASELINE) {
			getTimestampLock(tid, t, true);
			return;
		}
		try {
			while(!this.rowLocks[tid].tryAcquire(numTasks,TIME_OUT, java.util.concurrent.TimeUnit.SECONDS)) {
				System.out.println(t.toString()+" Waiting for write lock of tuple "+tid+ " Deadlock? held="+t.myWriteLocks());
			}
			t.writeLockGranted(tid);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new Transaction.AbortException();
		}
	}
	
	/**
	 * Release a non exclusive lock on this tuple.
	 * @param tid
	 */
	public void releaseReadLock(final int tid){
		if(strategy == Strategy.BASELINE) this.rowLocks[tid].release();
		else throw new IllegalStateException("Timestamp mode requires the lock owner");
	}

	public void releaseReadLock(final int tid, Transaction owner){
		if(strategy == Strategy.BASELINE) releaseReadLock(tid);
		else releaseTimestampLock(tid, owner, false);
		owner.readLockReleased(tid);
	}
	
	/**
	 * Release an exclusive lock, by giving back all permits.
	 * @param tid
	 */
	public void releaseWriteLock(final int tid){
		if(strategy == Strategy.BASELINE) this.rowLocks[tid].release(numTasks);
		else throw new IllegalStateException("Timestamp mode requires the lock owner");
	}

	public void releaseWriteLock(final int tid, Transaction owner){
		if(strategy == Strategy.BASELINE) releaseWriteLock(tid);
		else releaseTimestampLock(tid, owner, true);
	}

	// Task 2: transaction lifecycle and cooperative cancellation.
	synchronized void beginTransaction(Transaction t) {
		t.begin_of_transaction();
		if(t.timestamp < 0) t.timestamp = ++nextTimestamp;
		t.active = true;
	}

	synchronized void finishTransaction(Transaction t) {
		t.checkAbort(); // atomic with a potential cancellation request
		if(t instanceof Writer) ((Writer)t).comitted.set(true);
		t.active = false;
		t.timestamp = -1;
	}

	// The requesting thread never performs the victim's rollback.
	public synchronized boolean requestAbort(Transaction t) {
		if(!t.active || !t.abortRequested.compareAndSet(false, true)) return false;
		notifyAll(); // wake a victim blocked on a row lock
		return true;
	}

	synchronized void rolledBack(Transaction t) {
		t.active = false;
		t.isRolledBack.set(true);
		t.aborts++;
		notifyAll();
	}

	private boolean preferred(Transaction requester, Transaction owner) {
		return strategy == Strategy.OLDER_FIRST ? requester.timestamp < owner.timestamp
				: requester.timestamp > owner.timestamp;
	}

	private void wound(Transaction requester, Transaction owner) {
		if(owner != null && owner != requester && owner.active && preferred(requester, owner))
			if(requestAbort(owner)) wounds++;
	}

	private synchronized void getTimestampLock(int tid, Transaction t, boolean write) {
		int permits = write ? numTasks : 1;
		while(true) {
			t.checkAbort();
			if(rowLocks[tid].tryAcquire(permits)) {
				if(write) {
					writeOwner[tid] = t;
					t.writeLockGranted(tid);
				}else {
					readOwner[tid] = t; // the homework has exactly one Reader
					t.readLockGranted(tid);
				}
				return;
			}
			wound(t, writeOwner[tid]);
			if(write) wound(t, readOwner[tid]);
			// If a lower-priority owner was wounded, it rolls back at its
			// next safe point. Otherwise we wait for the higher-priority owner.
			lockWaiters[tid]++;
			try {
				wait(); // releases this monitor; no lock is acquired while sleeping
			}catch(InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new Transaction.AbortException();
			}finally {
				lockWaiters[tid]--;
			}
		}
	}

	private synchronized void releaseTimestampLock(int tid, Transaction t, boolean write) {
		Transaction[] owners = write ? writeOwner : readOwner;
		if(owners[tid] != t) throw new IllegalStateException("Lock released by non-owner");
		owners[tid] = null;
		rowLocks[tid].release(write ? numTasks : 1);
		if(lockWaiters[tid] > 0) notifyAll();
	}

	synchronized boolean locksClean() {
		for(int i=0;i<numTuples;i++) {
			if(rowLocks[i].availablePermits()!=numTasks) return false;
			if(strategy != Strategy.BASELINE &&
					(readOwner[i]!=null || writeOwner[i]!=null || lockWaiters[i]!=0)) return false;
		}
		return true;
	}

	void writerFinished(int task, int aborts) {
		int done = tasksFinished.incrementAndGet();
		// Print timing separately from the Reader's last scan.
		if(done == numTasks) System.out.println("WRITER_TIME_MS=" + (System.nanoTime()-writerStart)/1_000_000);
		System.out.println("Done task "+task+". I am finisher number "+done+"; aborts="+aborts);
	}
	
	//You can play with these functions, but be careful. 
	void upgrateReadToWriteLock(final int tid){
		try {
			Semaphore s = this.rowLocks[tid];
			if(s.availablePermits()==numTasks) {
				System.err.println("I am sure you have no read lock on this tuple "+tid);
			}
			s.acquire(numTasks-1);//-1 Because we already use one permit for the read lock
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	void downgrateWriteToReadLock(final int tid){
		Semaphore s = this.rowLocks[tid];
		if(s.availablePermits()!=0) {
			System.err.println("There are permits left. So, no one has an exclusive lock "+tid);
		}
		s.release(numTasks-1);//we keep one permit, i.e., a read lock preventing anybody from getting an exclusive lock on this tuple
	}
}
