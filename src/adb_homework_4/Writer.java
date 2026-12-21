package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * This is simply a task attempting to hold many write locks for long time and updating major parts of the database.
 * @author Martin Schaeler martin.schaeler@kit.edu
 *
 *# Permission is hereby granted, free of charge, to any person obtaining a copy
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
public class Writer extends Transaction  {
	final int task;

	private static final long FIXED_WAIT_MS =
			Long.parseLong(System.getenv().getOrDefault("WAIT_TIME_MS", "100"));

	private static final WaitingStrategy WAIT_STRATEGY =
			getWaitingStrategy(System.getenv().get("WAIT_STRATEGY"));

	/**
	 * Contains the id's of the tuples that shall be updated.
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
	final int[] ids_to_update;
	/** Indicates whether the results of this transaction should be visible already. Is only used for checking by the reader.*/
	final public AtomicBoolean comitted = new AtomicBoolean(false); 
	final LockingTable table;
	final ArrayList<double[]> beforeImages= new ArrayList<double[]>();
	
	/**
	 * 
	 * @param id - some unique id
	 * @param t  - which table to we write to?
	 */
	public Writer(int id, LockingTable t){
		this.task  = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
		Arrays.fill(ids_to_update, -1);
		getTuplesForUpdate();
	}
	
	/**
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
	private void getTuplesForUpdate() {
		for(int q=0;q<ids_to_update.length;q++) { 
			int id;
			while(contains((id = table.rand.nextInt(table.numTuples)),this.ids_to_update));
			ids_to_update[q] = id;
		}
	}

	private boolean contains(int id, int[] array) {
		for(int v : array ) {
			if(v==id) {
				return true;
			}
		}
		return false;
	}

	@Override
	public void run() {
		if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
			table.getTableLock();		// (1) Exclusively lock the table
			update();					// (2) Do the work
			comitted.set(true);			// Needs to done before the locks are released
			table.releaseTableLock();	// (3) Release the exclusive lock
		}else if(table.isolationLevel == LockingTable.REPEATABLE_READ ||
				table.isolationLevel == LockingTable.READ_COMMITED) {
			// Task 2: retry the same logical transaction after a wound.
			while(true) {
				table.beginTransaction(this);
				try {
					if(table.isolationLevel == LockingTable.REPEATABLE_READ) update_repeatable_read();
					else update_read_commited();
					break;
				}catch(Transaction.AbortException e) {
					rollback();
					if(Thread.currentThread().isInterrupted()) return;
				}
			}
		}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
			update();
			comitted.set(true);
		}else{
			System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
			return;
		}
		
		System.out.println("Done task "+task+". I am finisher number "+table.tasksFinished.incrementAndGet());
	}

	void update_repeatable_read() {
		update_read_commited();
	}

	private enum WaitingStrategy {
		FIXED,
		EXPONENTIAL,
		RANDOMIZED
	}

	private static WaitingStrategy getWaitingStrategy(String value) {
		return WaitingStrategy.valueOf(value.toUpperCase());
	}

	private static long getWaitTimeMs(int attempt) {
		return switch (WAIT_STRATEGY) {
			case FIXED -> FIXED_WAIT_MS;
			case RANDOMIZED -> ThreadLocalRandom.current()
					.nextLong(50, 500 + 1);
			case EXPONENTIAL -> {
				long wait = 50;
				for (int i = 0; i < attempt && wait < 500; i++) {
					wait = Math.min(wait * 2, 500);
				}
				yield wait;
			}
		};
	}

	void update_read_commited() {
		int attempt = 0;

		// 1: Acquire all write locks and keep trying until successful
		while (true) {
			checkAbort();
			boolean allLocksAcquired = true;

			for (int tid : ids_to_update) {
				if (!table.tryGetWriteLock(tid, this)) {
					allLocksAcquired = false;
					break;
				}
			}

			if (allLocksAcquired) {
				break;
			}

			// 2: If any lock is unavailable, release all acquired locks, wait, and try again.
			for (int tid : new ArrayList<>(myWriteLocks)) {
				table.releaseWriteLock(tid, this);
			}
			myWriteLocks.clear();

			// Backoff mechanic to wait before retrying
			try {
				final var ms = getWaitTimeMs(attempt++);
				System.out.println("Task " + task + " using " + WAIT_STRATEGY.toString() + ": is waiting for " + ms + " ms");
				Thread.sleep(ms);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new Transaction.AbortException();
			}
		}

		// 3: Once all locks are acquired, set updated value
		for (int tid : ids_to_update) {
			checkAbort();

			double new_value = table.rand.nextDouble() * table.maxValue;
			beforeImages.add(table.update(tid, task, new_value));
		}

		// 3: Mark finished, release all write locks, and clear the saved old values
		table.finishTransaction(this);

		for (int tid : ids_to_update) {
			table.releaseWriteLock(tid, this);
		}

		myWriteLocks.clear();
		beforeImages.clear();
	}
	
	/**
	 * Called if table.isolationLevel == LockingTable.USE_TABLE_LOCKS (after getting the table lock), or in case no locks are use at all (table.isolationLevel == LockingTable.READ_UN_COMMITED). 
	 */
	private void update() {
		for(int tid : ids_to_update) {
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
	}
	
	public String toString() {
		return "Task "+task +" updating "+ ( (ids_to_update.length < 10 ) ? Arrays.toString(ids_to_update) : "["+ids_to_update[0]+", "+ids_to_update[1]+", "+ids_to_update[2]+", ... ");
	}

	@Override
	public boolean rollback() {
		if(isRolledBack() || comitted.get()) return false;
		// Only this transaction's own thread calls rollback. The before image
		// of every completed update is recorded before checking for cancellation.
		for(int i=0;i<beforeImages.size();i++) {
			this.table.restoreOldTupleValues(beforeImages.get(i), myWriteLocks.get(i));
		}
		// An acquired lock may not yet have a before image; still release it.
		for(int tid : myWriteLocks) this.table.releaseWriteLock(tid, this);
		myWriteLocks.clear();
		beforeImages.clear();
		while(!myReadLocks.isEmpty())
			this.table.releaseReadLock(nextReadLockToRelease(), this);
		table.rolledBack(this);
		return true;
	}
}
