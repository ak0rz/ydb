#pragma once

#include "blobstorage_pdisk.h"
#include "blobstorage_pdisk_mon.h"
#include "blobstorage_pdisk_device_overestimation.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/actors/util/thread.h>

namespace NKikimr::NPDisk {

// Completion-ordered, per-device accounting shared by both transports. Never
// share this state between PDisks or attribute shared-worker CPU to each disk.
class TPDiskIoAccounting {
public:
    TPDiskIoAccounting(std::shared_ptr<TPDiskCtx> pCtx, TPDiskMon& mon,
            ui64 seekCostNs, bool sharedWorkers)
        : PCtx(std::move(pCtx))
        , Mon(mon)
        , SeekCostNs(seekCostNs)
        , SharedWorkers(sharedWorkers)
    {}

    void Account(const TDeviceIoSample& sample) {
        const auto completedAt = static_cast<NHPTimer::STime>(sample.CompleteCycles);
        const auto submittedAt = static_cast<NHPTimer::STime>(sample.SubmitCycles);
        const auto start = Max(submittedAt, PrevEventGotAtCycle);
        const auto executionCycles = completedAt > start ? completedAt - start : 0;
        ui64 cost = sample.BaseCostNs;
        bool seek = submittedAt + static_cast<NHPTimer::STime>(SeekCostNs)
            / static_cast<NHPTimer::STime>(SeekCostNsToCyclesApproxDivisor) >= PrevEventGotAtCycle;
        if (sample.Size) {
            seek |= sample.Offset != EndOffset;
            EndOffset = sample.Offset + sample.Size;
            Mon.DeviceOverestimationMerged->Push(sample);
        }
        if (seek) {
            Mon.DeviceExpectedSeeks->Inc();
            cost += SeekCostNs;
        }
        *Mon.DeviceEstimatedCostNs += cost;
        *Mon.DeviceActualCostNs += HPNanoSeconds(executionCycles);
        if (PrevEstimationAtCycle > completedAt) {
            PrevEstimationAtCycle = completedAt;
        }
        if (HPMilliSeconds(completedAt - PrevEstimationAtCycle) >= OverestimationWindowMs) {
            const auto ratio = ComputeOverestimationRatio(
                *Mon.DeviceEstimatedCostNs - PrevEstimatedCostNs,
                *Mon.DeviceActualCostNs - PrevActualCostNs + OverestimationActualCostBiasNs);
            PrevEstimatedCostNs = *Mon.DeviceEstimatedCostNs;
            PrevActualCostNs = *Mon.DeviceActualCostNs;
            PrevEstimationAtCycle = completedAt;
            if (!SharedWorkers) {
                *Mon.GetThreadCPU = ThreadCPUTime();
            }
            const auto window = Mon.DeviceOverestimationMerged->ComputeAndReset(SeekCostNs);
            const auto merged = ComputeOverestimationRatio(
                window.EstimatedNs, window.ActualNs + OverestimationActualCostBiasNs);
            *Mon.DeviceOverestimationRatioMerged = merged.OverestimationRatio;
            *Mon.DeviceNonperformanceMsMerged = merged.NonperformanceMs;
            *Mon.DeviceOverestimationDroppedSamples = Mon.DeviceOverestimationMerged->GetDroppedSamples();
            const auto& published = SelectPublishedOverestimationResult(UseMerged(), ratio, merged);
            *Mon.DeviceOverestimationRatio = published.OverestimationRatio;
            *Mon.DeviceNonperformanceMs = published.NonperformanceMs;
        }
        PrevEventGotAtCycle = completedAt;
    }

private:
    bool UseMerged() const {
        if (PCtx && PCtx->ActorSystem) {
            if (auto* appData = PCtx->ActorSystem->AppData<TAppData>()) {
                if (appData->Icb) {
                    if (auto control = appData->Icb->PDiskControls.UseDeviceOverestimationRatioMerged.AtomicLoad()) {
                        return control->Get() != 0;
                    }
                }
            }
        }
        return true;
    }

    const std::shared_ptr<TPDiskCtx> PCtx;
    TPDiskMon& Mon;
    const ui64 SeekCostNs;
    const bool SharedWorkers;
    ui64 EndOffset = 0;
    NHPTimer::STime PrevEventGotAtCycle = HPNow();
    NHPTimer::STime PrevEstimationAtCycle = HPNow();
    ui64 PrevEstimatedCostNs = 0;
    ui64 PrevActualCostNs = 0;
};

} // namespace NKikimr::NPDisk
