/*
 * Copyright 2023 PixelsDB.
 *
 * This file is part of Pixels.
 *
 * Pixels is free software: you can redistribute it and/or modify
 * it under the terms of the Affero GNU General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Pixels is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * Affero GNU General Public License for more details.
 *
 * You should have received a copy of the Affero GNU General Public
 * License along with Pixels.  If not, see
 * <https://www.gnu.org/licenses/>.
 */
package io.pixelsdb.pixels.planner.coordinate;

import io.pixelsdb.pixels.common.exception.WorkerCoordinateException;
import io.pixelsdb.pixels.common.task.Task;
import io.pixelsdb.pixels.common.task.TaskQueue;
import io.pixelsdb.pixels.common.task.Worker;
import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.common.utils.Constants;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * The coordinator of a query execution stage.
 * @author hank
 * @create 2023-09-22
 */
public class StageCoordinator
{
    private static final Logger log = LogManager.getLogger(StageCoordinator.class);
    private static final int WorkerTaskParallelism;

    static
    {
        WorkerTaskParallelism = Integer.parseInt(ConfigFactory.Instance()
                .getProperty("executor.intra.worker.parallelism"));
    }

    /**
     * The stage id of this stage.
     */
    private final int stageId;
    /**
     * Whether this stage is queued. A queued stage
     */
    private final boolean isQueued;
    /**
     * The number of workers in the down-stream stage. It is only valid if the down-stream stage is non-queued.
     */
    private int downStreamWorkerNum;
    /**
     * The number of workers in this stage. It is zero if this is a queued stage.
     */
    private final int fixedWorkerNum;
    /**
     * The task queue for a queued stage. It is null if this is a non-queued stage.
     */
    private final TaskQueue<Task> taskQueue;
    /**
     * Mapping from worker index to worker.
     */
    private final Map<Long, Worker<CFWorkerInfo>> workerIdToWorkers = new ConcurrentHashMap<>();
    /**
     * The workers of this stage. It is used for dependency checking, no concurrent reads and writes.
     */
    private final List<Worker<CFWorkerInfo>> workers = new ArrayList<>();
    /**
     * Mapping from the global worker id to the intra-stage worker index.
     */
    private final Map<Long, List<Integer>> workerIdToWorkerIndex = new ConcurrentHashMap<>();
    /**
     * The counter used to assign worker index.
     */
    private int workerIndexAssigner;
    /**
     * The number of workers in the left child stage.
     */
    private int leftChildWorkerNum;
    /**
     * The number of workers in the right child stage.
     */
    private int rightChildWorkerNum;
    private final Object lock = new Object();
    private int pullSize = WorkerTaskParallelism;
    private volatile boolean closed;
    private String batchKey;
    private volatile boolean batchOpen;
    private final Map<Long, Integer> claims = new ConcurrentHashMap<>();

    public void openBatch()
    {
        synchronized (lock)
        {
            if (closed || batchKey == null || batchOpen)
                throw new IllegalStateException("Batch stage unavailable");
            batchOpen = true;
        }
    }

    boolean accepts(CFWorkerInfo info)
    {
        return !closed && (batchKey == null || (batchOpen && batchKey.equals(info.getOperatorName())));
    }

    boolean acknowledge(long workerId, int taskId, boolean success)
    {
        if (batchKey == null)
        {
            completeTask(taskId, success);
            return true;
        }
        synchronized (lock)
        {
            Worker<CFWorkerInfo> worker = workerIdToWorkers.get(workerId);
            if (closed || worker == null || !worker.isAlive() || !claims.remove(workerId, taskId))
                return false;
            Task task = taskQueue.complete(taskId, success);
            return task != null && task.getStatus() == (success ? Task.Status.COMPLETE : Task.Status.FAILED);
        }
    }

    /** A batch input already contains the splits that one worker handles in parallel. */
    public static StageCoordinator queuedBatch(int stageId, List<Task> tasks)
    {
        StageCoordinator stage = new StageCoordinator(stageId, tasks);
        stage.pullSize = 1;
        stage.batchKey = tasks.get(0).getPayload();
        return stage;
    }

    void releaseWorkers()
    {
        synchronized (lock)
        {
            closed = true;
            claims.clear();
            workers.forEach(CFWorkerManager.Instance()::removeWorker);
            workers.clear();
            workerIdToWorkers.clear();
            workerIdToWorkerIndex.clear();
            lock.notifyAll();
        }
    }

    public boolean allTasksSucceeded()
    {
        synchronized (lock)
        {
            return isQueued && taskQueue.getAllTasks().stream()
                    .allMatch(task -> task.getStatus() == Task.Status.COMPLETE);
        }
    }

    /**
     * Create a non-queued stage coordinator with a fixed number of workers in this stage. Non-queued stage coordinator
     * is used when the upstream (child) stage has a wide dependency on this stage. The tasks in a non-queued stage
     * are send directly to the workers, thus the workers does not need to call {@link #getTasksToRun(long)} on this
     * stage coordinator. However, the workers still need to register by calling {@link #addWorker(Worker)} when they
     * are up and running. The stage coordinator will notify the child stage waits on {@link #waitForAllWorkersReady()}
     * when all the workers in this stage are registered (i.e., up and running). This is required by a wide dependency.
     * @param stageId the id of this stage
     * @param workerNum the fixed number of workers in this stage
     */
    public StageCoordinator(int stageId, int workerNum)
    {
        this.stageId = stageId;
        this.isQueued = false;
        this.fixedWorkerNum = workerNum;
        this.taskQueue = null;
        this.downStreamWorkerNum = 0;
        this.workerIndexAssigner = 0;
        this.leftChildWorkerNum = 0;
        this.rightChildWorkerNum = 0;
    }

    /**
     * Same as {@link #StageCoordinator(int, int)}, besides specifying the beginning value of worker index.
     * @param stageId the id of this stage
     * @param workerNum the fixed number of workers in this stage
     * @param workerIndexBegin the beginning of worker index for this stage
     */
    public StageCoordinator(int stageId, int workerNum, int workerIndexBegin)
    {
        this.stageId = stageId;
        this.isQueued = false;
        this.fixedWorkerNum = workerNum;
        this.taskQueue = null;
        this.downStreamWorkerNum = 0;
        this.workerIndexAssigner = workerIndexBegin;
        this.leftChildWorkerNum = 0;
        this.rightChildWorkerNum = 0;
    }

    /**
     * Create a queued stage coordinator with a list of pending tasks. Queued stage coordinator is used when the
     * upstream (child) stage does not exist or has a narrow dependency on this stage. The stage coordinator will
     * notify the child stage waits on {@link #waitForAllWorkersReady()} when there is none tasks pending in this
     * stage (i.e., when all the tasks are assigned to corresponding workers, meaning no more workers will be added).
     * @param stageId the id of this stage
     * @param pendingTasks the pending tasks to be executed in this stage
     */
    public StageCoordinator(int stageId, List<Task> pendingTasks)
    {
        this.stageId = stageId;
        this.isQueued = true;
        this.fixedWorkerNum = 0;
        this.taskQueue = new TaskQueue<>(pendingTasks);
        this.downStreamWorkerNum = 0;
        this.workerIndexAssigner = 0;
        this.leftChildWorkerNum = 0;
        this.rightChildWorkerNum = 0;
    }
    
    /**
     * Same as {@link #StageCoordinator(int, List)}, besides specifying the beginning value of worker index.
     * @param stageId the id of this stage
     * @param pendingTasks the pending tasks to be executed in this stage
     * @param workerIndexBegin  the beginning of worker index for this stage
     */
    public StageCoordinator(int stageId, List<Task> pendingTasks, int workerIndexBegin)
    {
        this.stageId = stageId;
        this.isQueued = true;
        this.fixedWorkerNum = 0;
        this.taskQueue = new TaskQueue<>(pendingTasks);
        this.downStreamWorkerNum = 0;
        this.workerIndexAssigner = workerIndexBegin;
        this.leftChildWorkerNum = 0;
        this.rightChildWorkerNum = 0;
    }

    /**
     * Add (register) a worker into this stage coordinator.
     * @param worker the worker to be added
     */
    public void addWorker(Worker<CFWorkerInfo> worker)
    {
        synchronized (this.lock)
        {
            workerIdToWorkers.put(worker.getWorkerId(), worker);
            if (worker.getWorkerInfo().getOperatorName().equals(Constants.PARTITION_OPERATOR_NAME) ||
                    worker.getWorkerInfo().getOperatorName().equals(Constants.PARTITION_JOIN_OPERATOR_NAME))
            {
                worker.setWorkerPortIndex(workerIndexAssigner);
                workerIndexAssigner++;
            } else if (worker.getWorkerInfo().getOperatorName().equals(Constants.BROADCAST_JOIN_OPERATOR_NAME))
            {
                if (downStreamWorkerNum != 0)
                {
                    workerIdToWorkerIndex.put(worker.getWorkerId(),
                            Collections.singletonList(workerIndexAssigner % downStreamWorkerNum) );
                    // down stage is partitioned join
                    // so one worker writes to one port of worker in next stage
                    worker.setWorkerPortIndex(workerIndexAssigner);
                    workerIndexAssigner++;
                }
            }
            this.workers.add(worker);
            if (!this.isQueued && this.workers.size() == this.fixedWorkerNum)
            {
                this.lock.notifyAll();
            }
        }
    }

    /**
     * Get a batch of tasks from the task queue to execute by a worker. This method should only be called on a
     * queued stage. The number of tasks in a batch usually equals to the task parallelism in a worker, which is
     * configured in pixels.properties.
     * @param workerId the id of the worker
     * @return the batch of tasks
     * @throws WorkerCoordinateException if the worker of the id does not exist
     */
    public List<Task> getTasksToRun(long workerId) throws WorkerCoordinateException
    {
        checkArgument(this.isQueued && this.taskQueue != null,
                "can not get task to run on a non-queued stage");
        Worker<CFWorkerInfo> worker = this.workerIdToWorkers.get(workerId);
        if (worker != null && worker.isAlive() && !closed && !claims.containsKey(workerId))
        {
            List<Task> tasks = new ArrayList<>(pullSize);
            for (int i = 0; i < pullSize; ++i)
            {
                Task task = this.taskQueue.pollPendingAndRun(worker);
                if (task == null)
                {
                    break;
                }
                if (batchKey != null && claims.putIfAbsent(workerId, task.getTaskId()) != null)
                    throw new WorkerCoordinateException("Concurrent claims for one batch worker");
                tasks.add(task);
            }
            if (!this.taskQueue.hasPending())
            {
                synchronized (this.lock)
                {
                    this.lock.notifyAll();
                }
            }
            return tasks;
        }
        else
        {
            String msg = "worker of id " + workerId + "does not exist";
            log.error(msg);
            throw new WorkerCoordinateException(msg);
        }
    }

    /**
     * Complete a task on a queued stage. This method should not be called on non-queued stage.
     * @param taskId the task id
     * @param success whether the task is completed successfully or not
     */
    public void completeTask(int taskId, boolean success)
    {
        checkArgument(this.isQueued && this.taskQueue != null,
                "can not complete task on a non-queued stage");
        synchronized (lock) { this.taskQueue.complete(taskId, success); }
    }

    /**
     * Get the worker with the worker id.
     * @param workerId the worker id
     * @return the worker
     */
    public Worker<CFWorkerInfo> getWorker(long workerId)
    {
        return this.workerIdToWorkers.get(workerId);
    }

    /**
     * Get the index of the worker in this stage, the index starts from 0 or a non-negative value specified in
     * {@link #StageCoordinator(int, int, int)} or {@link #StageCoordinator(int, List, int)}.
     * @param workerId the (global) id of the worker
     * @return the index of the worker in this stage, or < 0 if the worker is not found
     */
    public List<Integer> getWorkerIndex(long workerId)
    {
        List<Integer> index = this.workerIdToWorkerIndex.get(workerId);
        if (index != null)
        {
            return index;
        }
        return null;
    }

    /**
     * Block and wait for all the workers on this stage to ready.
     */
    public void waitForAllWorkersReady()
    {
        synchronized (this.lock)
        {
            if (this.isQueued && this.taskQueue != null)
            {
                while (!closed && this.taskQueue.hasPending())
                {
                    try
                    {
                        this.lock.wait();
                    } catch (InterruptedException e)
                    {
                        log.error("interrupted while waiting for the pending tasks to be executed");
                    }
                }
            }
            else
            {
                while (!closed && this.workers.size() < this.fixedWorkerNum)
                {
                    try
                    {
                        this.lock.wait();
                    } catch (InterruptedException e)
                    {
                        log.error("interrupted while waiting workers to arrive");
                    }
                }
            }
        }
    }
    // todo: should we write a "waitForWorkerReady(int workerId)" method in WorkerCoordinateServiceImpl
    //  for non-wide stages? Currently, we only have "waitForAllWorkersReady()" for wide stages.

    public int getStageId()
    {
        return this.stageId;
    }

    public List<Worker<CFWorkerInfo>> getWorkers()
    {
        return this.workers;
    }

    public void setDownStreamWorkerNum(int downStreamWorkerNum)
    {
        this.downStreamWorkerNum = downStreamWorkerNum;
    }

    public int getFixedWorkerNum()
    {
        return this.fixedWorkerNum;
    }

    public void setLeftChildWorkerNum(int num)
    {
        leftChildWorkerNum = num;
    }

    public int getLeftChildWorkerNum()
    {
        return leftChildWorkerNum;
    }

    public boolean leftChildWorkerIsEmpty()
    {
        return leftChildWorkerNum == 0;
    }

    public void setRightChildWorkerNum(int num)
    {
        rightChildWorkerNum = num;
    }

    public int getRightChildWorkerNum()
    {
        return rightChildWorkerNum;
    }

    public boolean rightChildWorkerIsEmpty()
    {
        return rightChildWorkerNum == 0;
    }
}
