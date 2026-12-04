import { order } from '../values.mjs';

// 交接状态是按代理物化、可重放的投影：每个主题只看最新一份交接。
// 旧条目保留在数组中用于审计与分类，不再参与现行裁决。
export function handoverAt(handovers, topic) {
  let found = null;
  for (const entry of handovers) {
    if (entry.topic === topic && (!found || order(entry.id, found.id) > 0)) found = entry;
  }
  return found;
}

export function isPending(entry) {
  return Boolean(entry) && entry.cancelledAt === null && entry.confirmedAt === null;
}

export function isConfirmed(entry, at) {
  return Boolean(entry) && entry.cancelledAt === null && entry.confirmedAt !== null &&
    (at === undefined || entry.confirmedAt <= at);
}

function onIncomingSide(entry, principal) {
  return principal === entry.incomingPrincipal || principal === entry.incomingDuty;
}

function onOutgoingSide(entry, principal) {
  return principal === entry.outgoingPrincipal || principal === entry.outgoingDuty;
}

// 留存写入/清除裁决：未确认时新负责人不得顶替旧留存；确认后旧负责人不得再改动。
export function retainedWriteGate(handovers, topic, principal, hasBytes, at) {
  const entry = handoverAt(handovers, topic);
  if (!entry || entry.cancelledAt !== null) return { allowed: true };
  if (isPending(entry)) {
    if (onIncomingSide(entry, principal)) {
      return { allowed: false, reason: 'handover_pending', handover: entry.id };
    }
    return { allowed: true };
  }
  if (entry.confirmedAt > at) return { allowed: true };
  if (onOutgoingSide(entry, principal)) {
    return { allowed: false, reason: 'handover_transferred', handover: entry.id };
  }
  // 已确认交接的新负责人就是该主题留存的现行所有者。
  return { allowed: true, owner: onIncomingSide(entry, principal) };
}

// 再次订阅能否读到某条留存：同时核对是否真的接管该用途，以及记录有效期/旧组宽限期。
export function retainedReadGate(handovers, record, principal, at) {
  const entry = handoverAt(handovers, record.topic);
  if (!entry || entry.cancelledAt !== null) return { allowed: true };
  if (isPending(entry)) {
    // 未确认前，新值班组一订阅也不能收到尚未接管的旧告警。
    if (onIncomingSide(entry, principal)) {
      return { allowed: false, reason: 'handover_pending', handover: entry.id };
    }
    return { allowed: true };
  }
  if (at > entry.validUntil) {
    return { allowed: false, reason: 'retained_expired', handover: entry.id };
  }
  if (onIncomingSide(entry, principal)) return { allowed: true, handover: entry.id };
  if (onOutgoingSide(entry, principal)) {
    return at <= entry.graceUntil
      ? { allowed: true, handover: entry.id, grace: true }
      : { allowed: false, reason: 'handover_grace_ended', handover: entry.id };
  }
  // 与交接双方无关的主体仍按现行订阅权限处理。
  return { allowed: true };
}
