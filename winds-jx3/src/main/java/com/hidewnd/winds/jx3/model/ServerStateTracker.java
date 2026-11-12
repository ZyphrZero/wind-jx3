package com.hidewnd.winds.jx3.model;

import java.time.Instant;

/** 每个网关独立确认状态；未知结果打断候选序列，入库成功后才提交变化。 */
public class ServerStateTracker {
    private String confirmedStatus;
    private ProbeStatus candidate;
    private int consecutiveObservations;
    private Instant firstObservedAt;
    private ProbeStatus lastProbeStatus;

    public ServerTransition observe(ProbeStatus result, Instant now) {
        lastProbeStatus = result;
        if (result == ProbeStatus.UNKNOWN) {
            candidate = null;
            consecutiveObservations = 0;
            return null;
        }
        if (candidate != result) {
            candidate = result;
            consecutiveObservations = 1;
            firstObservedAt = now;
            return null;
        }
        // 维护期间可能一直连接超时；连续五次才确认不可达，其余明确结果仍需两次。
        int requiredObservations = result == ProbeStatus.TIMEOUT ? 5 : 2;
        consecutiveObservations = Math.min(consecutiveObservations + 1, requiredObservations);
        if (consecutiveObservations < requiredObservations) {
            return null;
        }
        String status = result == ProbeStatus.REACHABLE ? "reachable" : "unreachable";
        // 首次基线也只提出候选，由服务在保存成功后统一确认。
        return status.equals(confirmedStatus)
                ? null
                : new ServerTransition(status, firstObservedAt);
    }

    public String getConfirmedStatus() {
        return confirmedStatus;
    }

    public ProbeStatus getLastProbeStatus() {
        return lastProbeStatus;
    }

    public void confirm(String status) {
        confirmedStatus = status;
    }
}
