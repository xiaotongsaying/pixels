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

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.pixelsdb.pixels.common.error.ErrorCode;
import io.pixelsdb.pixels.common.exception.WorkerCoordinateException;
import io.pixelsdb.pixels.common.lease.Lease;
import io.pixelsdb.pixels.common.task.Task;
import io.pixelsdb.pixels.common.task.Worker;
import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.turbo.TurboProto;
import io.pixelsdb.pixels.turbo.WorkerCoordinateServiceGrpc;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;

import static io.pixelsdb.pixels.common.error.ErrorCode.SUCCESS;

/**
 * @author hank
 * @create 2023-07-31
 */
public class WorkerCoordinateServiceImpl extends WorkerCoordinateServiceGrpc.WorkerCoordinateServiceImplBase
{
    private static final Logger log = LogManager.getLogger(WorkerCoordinateServiceImpl.class);
    private static final long WorkerLeasePeriodMs;

    static
    {
        WorkerLeasePeriodMs = Long.parseLong(ConfigFactory.Instance().getProperty("executor.worker.lease.period.ms"));
    }

    private Worker<CFWorkerInfo> findWorker(long id, StreamObserver<?> response)
    {
        Worker<CFWorkerInfo> worker = CFWorkerManager.Instance().getCFWorker(id);
        if (worker == null) response.onError(Status.NOT_FOUND.withDescription("Unknown worker").asRuntimeException());
        return worker;
    }

    private PlanCoordinator findPlan(CFWorkerInfo info, StreamObserver<?> response)
    {
        PlanCoordinator plan = PlanCoordinatorFactory.Instance().getPlanCoordinator(info.getTransId());
        if (plan == null) response.onError(Status.NOT_FOUND.withDescription("Expired worker plan").asRuntimeException());
        return plan;
    }

    @Override
    public void registerWorker(TurboProto.RegisterWorkerRequest request,
                               StreamObserver<TurboProto.RegisterWorkerResponse> responseObserver)
    {
        CFWorkerInfo workerInfo = new CFWorkerInfo(request.getWorkerInfo());
        PlanCoordinator plan = PlanCoordinatorFactory.Instance().getPlanCoordinator(workerInfo.getTransId());
        StageCoordinator stageCoordinator = plan == null ? null : plan.getStageCoordinator(workerInfo.getStageId());
        if (stageCoordinator == null || !stageCoordinator.accepts(workerInfo))
        {
            // An expired query or a worker contacting the wrong JVM must not leak a worker.
            responseObserver.onError(Status.NOT_FOUND.withDescription("Unknown worker plan or stage").asRuntimeException());
            return;
        }
        Lease lease = new Lease(System.currentTimeMillis(), WorkerLeasePeriodMs);
        long workerId = CFWorkerManager.Instance().createWorkerId();
        Worker<CFWorkerInfo> worker = new Worker<>(workerId, lease, 0, workerInfo);
        // Serialize publication with removal. A late registration cannot outlive its query.
        synchronized (plan)
        {
            if (PlanCoordinatorFactory.Instance().getPlanCoordinator(workerInfo.getTransId()) != plan)
            {
                responseObserver.onError(Status.NOT_FOUND.withDescription("Expired worker plan").asRuntimeException());
                return;
            }
            stageCoordinator.addWorker(worker);
            CFWorkerManager.Instance().registerCFWorker(worker);
        }
        log.debug("register worker, local address: {}, transId: {}, stageId: {}, workerId: {}",
                workerInfo.getIp(), workerInfo.getTransId(), workerInfo.getStageId(), workerId);
        TurboProto.RegisterWorkerResponse response = TurboProto.RegisterWorkerResponse.newBuilder()
                .setErrorCode(SUCCESS).setWorkerId(workerId).setWorkerPortIndex(worker.getWorkerPortIndex()).setLeasePeriodMs(lease.getPeriodMs())
                .setLeaseStartTimeMs(lease.getStartMs()).build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void getDownstreamWorkers(TurboProto.GetDownstreamWorkersRequest request,
                                     StreamObserver<TurboProto.GetDownstreamWorkersResponse> responseObserver)
    {
        long workerId = request.getWorkerId();
        Worker<CFWorkerInfo> worker = findWorker(workerId, responseObserver);
        if (worker == null) return;
        CFWorkerInfo workerInfo = worker.getWorkerInfo();
        PlanCoordinator planCoordinator = findPlan(workerInfo, responseObserver);
        if (planCoordinator == null) return;
        StageDependency dependency = planCoordinator.getStageDependency(workerInfo.getStageId());
        TurboProto.GetDownstreamWorkersResponse.Builder builder = TurboProto.GetDownstreamWorkersResponse.newBuilder();
        if (dependency.hasDownstreamStage())
        {
            boolean isWide = dependency.isWide();
            StageCoordinator dependentStage = planCoordinator.getStageCoordinator(dependency.getDownStreamStageId());
            dependentStage.waitForAllWorkersReady();
            List<Worker<CFWorkerInfo>> downStreamWorkers = dependentStage.getWorkers();
            if (isWide)
            {
                builder.setErrorCode(SUCCESS);
                for (Worker<CFWorkerInfo> downStreamWorker : downStreamWorkers)
                {
                    builder.addDownstreamWorkers(downStreamWorker.getWorkerInfo().toProto());
                }
            }
            else
            {
                List<Integer> workerIndex = planCoordinator.getStageCoordinator(workerInfo.getStageId()).getWorkerIndex(workerId);
                if (workerIndex == null)
                {
                    builder.setErrorCode(ErrorCode.WORKER_COORDINATE_WORKER_NOT_FOUND);
                }
                else
                {
                    for (Integer index : workerIndex)
                    {
                        // get the worker with the same index in the downstream stage as the downstream worker
                        builder.setErrorCode(SUCCESS);
                        if (index < downStreamWorkers.size())
                        {
                            builder.addDownstreamWorkers(downStreamWorkers.get(index).getWorkerInfo().toProto());
                        }
                    }
                }
            }
        }
        else
        {
            builder.setErrorCode(ErrorCode.WORKER_COORDINATE_NO_DOWNSTREAM);
        }
        responseObserver.onNext(builder.build());
        responseObserver.onCompleted();
    }

    @Override
    public void getTasksToExecute(TurboProto.GetTasksToExecuteRequest request,
                                  StreamObserver<TurboProto.GetTasksToExecuteResponse> responseObserver)
    {
        long workerId = request.getWorkerId();
        Worker<CFWorkerInfo> worker = findWorker(workerId, responseObserver);
        if (worker == null) return;
        CFWorkerInfo workerInfo = worker.getWorkerInfo();
        PlanCoordinator planCoordinator = findPlan(workerInfo, responseObserver);
        if (planCoordinator == null) return;
        StageCoordinator stageCoordinator = planCoordinator.getStageCoordinator(workerInfo.getStageId());
        TurboProto.GetTasksToExecuteResponse.Builder builder = TurboProto.GetTasksToExecuteResponse.newBuilder();
        try
        {
            List<Task> tasks = stageCoordinator.getTasksToRun(workerId);
            if (tasks.isEmpty())
            {
                builder.setErrorCode(ErrorCode.WORKER_COORDINATE_END_OF_TASKS);
            }
            else
            {
                builder.setErrorCode(SUCCESS);
                for (Task task : tasks)
                {
                    builder.addTaskInputs(TurboProto.TaskInput.newBuilder()
                            .setTaskId(task.getTaskId()).setPayload(task.getPayload()));
                }
            }
        } catch (WorkerCoordinateException e)
        {
            builder.setErrorCode(ErrorCode.WORKER_COORDINATE_WORKER_NOT_FOUND);
        }
        responseObserver.onNext(builder.build());
        responseObserver.onCompleted();
    }

    @Override
    public void completeTasks(TurboProto.CompleteTasksRequest request,
                              StreamObserver<TurboProto.CompleteTasksResponse> responseObserver)
    {
        long workerId = request.getWorkerId();
        List<TurboProto.TaskResult> taskResults = request.getTaskResultsList();
        Worker<CFWorkerInfo> worker = findWorker(workerId, responseObserver);
        if (worker == null) return;
        CFWorkerInfo workerInfo = worker.getWorkerInfo();
        PlanCoordinator planCoordinator = findPlan(workerInfo, responseObserver);
        if (planCoordinator == null) return;
        StageCoordinator stageCoordinator = planCoordinator.getStageCoordinator(workerInfo.getStageId());
        TurboProto.CompleteTasksResponse.Builder builder = TurboProto.CompleteTasksResponse.newBuilder();
        for (TurboProto.TaskResult taskResult : taskResults)
        {
            if (!stageCoordinator.acknowledge(workerId, taskResult.getTaskId(), taskResult.getSuccess()))
            {
                responseObserver.onError(Status.FAILED_PRECONDITION
                        .withDescription("Invalid task owner, completion or lease").asRuntimeException());
                return;
            }
        }
        builder.setErrorCode(SUCCESS);
        responseObserver.onNext(builder.build());
        responseObserver.onCompleted();
    }

    @Override
    public void extendLease(TurboProto.ExtendLeaseRequest request,
                            StreamObserver<TurboProto.ExtendLeaseResponse> responseObserver)
    {
        long workerId = request.getWorkerId();
        Worker<CFWorkerInfo> worker = findWorker(workerId, responseObserver);
        if (worker == null) return;
        TurboProto.ExtendLeaseResponse.Builder builder = TurboProto.ExtendLeaseResponse.newBuilder();
        try
        {
            long startTimeMs = worker.extendLease();
            builder.setErrorCode(SUCCESS);
            builder.setLeaseStartTimeMs(startTimeMs);
        } catch (WorkerCoordinateException e)
        {
            log.error("failed to extend the lease as the worker is not alive");
            builder.setErrorCode(ErrorCode.WORKER_COORDINATE_LEASE_EXPIRED);
        }
        responseObserver.onNext(builder.build());
        responseObserver.onCompleted();
    }

    @Override
    public void terminateWorker(TurboProto.TerminateWorkerRequest request,
                                StreamObserver<TurboProto.TerminateWorkerResponse> responseObserver)
    {
        long workerId = request.getWorkerId();
        Worker<CFWorkerInfo> worker = findWorker(workerId, responseObserver);
        if (worker == null) return;
        TurboProto.TerminateWorkerResponse.Builder builder = TurboProto.TerminateWorkerResponse.newBuilder();
        worker.terminate();
        builder.setErrorCode(SUCCESS);
        responseObserver.onNext(builder.build());
        responseObserver.onCompleted();
    }
}
