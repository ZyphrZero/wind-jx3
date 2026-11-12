package com.hidewnd.winds.jx3.model;

/** TCP 连通、拒绝、超时和其他无法判定的结果。 */
public enum ProbeStatus {
    REACHABLE,
    REFUSED,
    TIMEOUT,
    UNKNOWN
}
