import { order } from '../values.mjs';
import { permittedPrincipal, publishGate } from '../acl/policy.mjs';
import { matches } from '../mqtt/topics.mjs';
import { retainedReadGate, retainedWriteGate } from './handovers.mjs';

export function retainedDecision(archive, handovers, account, broker, raw, at) {
  if (!raw.retain) return { allowed: true, kind: 'unchanged' };
  // 交接优先于普通所有者校验：未确认时新负责人不能写入，确认后旧负责人不能改动。
  const gate = retainedWriteGate(handovers, raw.topic, account.id, Boolean(raw.bytes), at);
  if (!gate.allowed) return { allowed: false, reason: gate.reason, handover: gate.handover };
  const last = archive.get(raw.topic);
  if (last && last.principal !== account.id && !gate.owner) {
    return { allowed: false, reason: 'retained_owner', last: last.offset };
  }
  if (!raw.bytes) {
    return { allowed: true, kind: last ? 'removed' : 'unchanged' };
  }
  if (!last && archive.size >= broker.maxRetained) {
    return { allowed: false, reason: 'retained_limit' };
  }
  return { allowed: true, kind: last ? 'replaced' : 'stored' };
}

export function applyRetained(archive, account, event, decision) {
  const raw = event.data;
  if (decision.kind === 'removed') {
    archive.delete(raw.topic);
  }
  if (decision.kind === 'stored' || decision.kind === 'replaced') {
    archive.set(raw.topic, {
      topic: raw.topic, principal: account.id, qos: raw.qos,
      bytes: raw.bytes, digest: raw.digest, offset: event.offset, at: event.at,
    });
  }
}

export function visibleRetained(archive, policy, broker) {
  const entries = [];
  const held = [];
  for (const record of archive.values()) {
    const group = permittedPrincipal(policy, broker, record.principal);
    const authorization = publishGate(group, record.topic, record.qos, true);
    if (authorization.allowed) entries.push(record);
    else held.push({ offset: record.offset, topic: record.topic, reason: authorization.reason });
  }
  return { entries: entries.sort((a, b) => order(a.topic, b.topic)), held };
}

// 订阅时逐条核对发布者现行授权与该订阅主体的交接资格（接管状态 + 有效期/宽限期）。
export function onSubscribe(archive, handovers, policy, broker, entry, principal, at) {
  const retained = [];
  const withheld = [];
  for (const record of [...archive.values()].sort((a, b) => order(a.topic, b.topic))) {
    if (!matches(entry.filter, record.topic)) continue;
    const group = permittedPrincipal(policy, broker, record.principal);
    const authorization = publishGate(group, record.topic, record.qos, true);
    if (!authorization.allowed) continue;
    const gate = retainedReadGate(handovers, record, principal, at);
    if (!gate.allowed) {
      withheld.push({ topic: record.topic, offset: record.offset, reason: gate.reason, handover: gate.handover });
      continue;
    }
    retained.push({ topic: record.topic, offset: record.offset, digest: record.digest,
      qos: Math.min(record.qos, entry.qos) });
  }
  return { retained, withheld };
}
