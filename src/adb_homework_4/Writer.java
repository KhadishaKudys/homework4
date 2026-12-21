package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Writer transaction using 2-phase locking with deadlock detection (wait-for graph).
 * @author Martin Schaeler martin.schaeler@kit.edu
 */
public class Writer extends Transaction {
	final int task;
	final int[] ids_to_update;
	final public AtomicBoolean comitted = new AtomicBoolean(false);
	final LockingTable table;
	final ArrayList<double[]> beforeImages = new ArrayList<double[]>();

	// Wait-for graph
	static final int READER = -1;
	static final ConcurrentHashMap<Integer, Integer> owner = new ConcurrentHashMap<>();   // row -> writer
	static final ConcurrentHashMap<Integer, Integer> waiting = new ConcurrentHashMap<>(); // tx -> row

	public Writer(int id, LockingTable t) {
		this.task = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
		Arrays.fill(ids_to_update, -1);
		getTuplesForUpdate();
	}


	private void getTuplesForUpdate() {
		for (int q = 0; q < ids_to_update.length; q++) {
			int id;
			while (contains((id = table.rand.nextInt(table.numTuples)), this.ids_to_update));
			ids_to_update[q] = id;
		}
	}

	private boolean contains(int id, int[] array) {
		for (int v : array) if (v == id) return true;
		return false;
	}

	@Override
	public void run() {
		if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
			table.getTableLock();
			update();
			comitted.set(true);
			table.releaseTableLock();
		} else if (table.isolationLevel == LockingTable.REPEATABLE_READ
				|| table.isolationLevel == LockingTable.READ_COMMITED) {
			int attempt = 0;
			while (true) {
				table.beginTransaction(this);
				if (tryTransaction()) break;
				undo();
				attempt++;
				try {
					Thread.sleep(Math.min(500L, 20L * attempt)); // backoff
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					return;
				}
			}
		} else {
			update();
			comitted.set(true);
		}
		System.out.println("Done task " + task + ". I am finisher number " + table.tasksFinished.incrementAndGet());
	}

	/** Returns false if chosen as deadlock victim or interrupted. */
	private boolean tryTransaction() {
		for (int tid : ids_to_update) {
			if (!lock(tid)) return false;
			double value = table.rand.nextDouble() * table.maxValue;
			beforeImages.add(table.update(tid, task, value));
		}
		table.finishTransaction(this); // commit
		releaseAll();
		return true;
	}

	private boolean lock(int tid) {
		waiting.put(task, tid);
		int tries = 0;
		while (!table.tryGetWriteLock(tid, this)) {
			if (++tries % 10 == 0 && isVictim()) {
				System.out.println("DEADLOCK: aborting task " + task);
				waiting.remove(task);
				return false;
			}
			try {
				Thread.sleep(5);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				waiting.remove(task);
				return false;
			}
		}
		owner.put(tid, task);
		waiting.remove(task);
		return true;
	}

	/** Are we in a cycle, and are we the youngest writer in it? */
	private boolean isVictim() {
		Set<Integer> seen = new HashSet<>();
		int current = task;
		int youngest = task;
		while (true) {
			Integer row = waiting.get(current);
			if (row == null) return false;
			Integer next = owner.get(row);
			if (next == null) {
				if (current == READER) return false;
				next = READER; // no writer holds it, so the Reader does
			}
			if (next == task) return youngest == task;
			if (!seen.add(next)) return false;
			youngest = Math.max(youngest, next);
			current = next;
		}
	}

	private void releaseAll() {
		for (int tid : myWriteLocks) {
			owner.remove(tid);
			table.releaseWriteLock(tid, this);
		}
		myWriteLocks.clear();
		beforeImages.clear();
	}

	private void undo() {
		for (int i = 0; i < beforeImages.size(); i++) {
			table.restoreOldTupleValues(beforeImages.get(i), myWriteLocks.get(i));
		}
		releaseAll();
		table.rolledBack(this);
	}

	@Override
	public boolean rollback() {
		if (comitted.get()) return false;
		undo();
		return true;
	}

	private void update() {
		for (int tid : ids_to_update) {
			table.update(tid, task, table.rand.nextDouble() * table.maxValue);
		}
	}

	public String toString() {
		return "Task " + task + " updating " + ((ids_to_update.length < 10)
				? Arrays.toString(ids_to_update)
				: "[" + ids_to_update[0] + ", " + ids_to_update[1] + ", " + ids_to_update[2] + ", ... ");
	}
}