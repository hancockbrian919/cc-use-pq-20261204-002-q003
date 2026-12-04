import { knownPolicy } from '../ledger/ingest.mjs';
import { loadState } from '../broker/state.mjs';
import { visibleRetained } from '../broker/retained.mjs';
import { handoverAt, isConfirmed, isPending, retainedReadGate } from '../broker/handovers.mjs';
import { sessionSnapshot } from '../broker/session.mjs';
import { filter, matches } from '../mqtt/topics.mjs';
import { id, integer, iso, need, object, order } from '../values.mjs';

function handoverSummary(handovers, record, at) {
  const entry = handoverAt(handovers, record.topic);
  if (!entry) return null;
  const status = entry.cancelledAt !== null ? 'cancelled'
    : isConfirmed(entry) ? (at > entry.validUntil ? 'expired' : 'confirmed') : 'pending_basis';
  return {
    id: entry.id, status, basis: entry.basis, basisMissing: isPending(entry),
    validUntil: entry.validUntil ? iso(entry.validUntil) : null,
    graceUntil: entry.graceUntil ? iso(entry.graceUntil) : null,
  };
}

function affected(record, sessions, handovers, at) {
  const current = [];
  const loses = [];
  const handoverBlocked = [];
  for (const session of sessions) {
    const filters = session.filters.filter((entry) => entry.receiveRetained && matches(entry.filter, record.topic));
    if (!filters.length) continue;
    const approved = filters.filter((entry) => entry.allowed);
    if (!approved.length) {
      const reasons = [...new Set(filters.map(({ reason }) => reason))].sort(order);
      loses.push({ session: session.id, reasons });
      continue;
    }
    // 再次订阅能否读到留存，还要核对该主体是否真的接管用途以及记录有效期/宽限期。
    const gate = retainedReadGate(handovers, record, session.principal, at);
    if (!gate.allowed) {
      handoverBlocked.push({ session: session.id, principal: session.principal, reason: gate.reason });
      continue;
    }
    current.push({ session: session.id, qos: Math.min(record.qos, Math.max(...approved.map(({ qos }) => qos))) });
  }
  return { eligibleIfResubscribed: current, excludedByGrant: loses, excludedByHandover: handoverBlocked };
}

export function retainedUsage(db, raw, at) {
  object(raw, 'retained-usage', ['broker'], ['filter', 'limit', 'after']);
  const broker = id(raw.broker, 'broker');
  const requested = raw.filter === undefined ? null : filter(raw.filter);
  const after = raw.after ?? '';
  if (after) need(typeof after === 'string' && after.length <= 256, 'bad_cursor', '主题查询游标无效');
  const limit = integer(raw.limit ?? 40, 1, 150, 'limit');
  const policy = knownPolicy(db, at, at);
  const cursor = db.cursor(broker);
  need(policy.brokers.has(broker) || cursor.body, 'unknown_broker', '没有这个代理的登记记录');
  const state = loadState(cursor.body);
  const checked = visibleRetained(state.retained, policy, broker);
  const suppressed = new Map(checked.held.map((item) => [item.topic, item.reason]));
  const sessions = sessionSnapshot(state, policy, broker);
  const candidates = [...state.retained.values()].filter(({ topic }) => topic > after && (!requested || matches(requested, topic)))
    .sort((a, b) => order(a.topic, b.topic));
  const items = candidates.slice(0, limit).map((record) => {
    const grantReason = suppressed.get(record.topic);
    const handover = handoverSummary(state.handovers, record, at);
    const expired = handover?.status === 'expired';
    const use = affected(record, sessions, state.handovers, at);
    let state2 = 'available';
    if (expired) state2 = 'expired';
    else if (grantReason) state2 = 'held';
    return {
      topic: record.topic, offset: record.offset, recordedAt: iso(record.at), publisher: record.principal,
      state: state2, reason: grantReason ?? null, handover,
      eligibleIfResubscribed: state2 === 'available' ? use.eligibleIfResubscribed : [],
      eligibleButHeld: state2 === 'held' ? use.eligibleIfResubscribed : [],
      excludedByGrant: use.excludedByGrant,
      excludedByHandover: state2 === 'available' ? use.excludedByHandover : [],
    };
  });
  return { broker, policy: policy.id, confirmedThrough: cursor.floor,
    items, next: candidates.length > limit ? items.at(-1).topic : null };
}
