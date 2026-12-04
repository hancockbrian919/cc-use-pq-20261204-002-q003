import { knownPolicy } from '../ledger/ingest.mjs';
import { loadState, saveState } from '../broker/state.mjs';
import { handoverAt, isConfirmed, isPending } from '../broker/handovers.mjs';
import { permittedPrincipal } from '../acl/policy.mjs';
import { name } from '../mqtt/topics.mjs';
import { id, integer, iso, need, object, order, str } from '../values.mjs';

function stateOf(db, broker) {
  const cursor = db.cursor(broker);
  return { cursor, state: loadState(cursor.body) };
}

// 登记一份待确认交接：此时还没有正式交接依据，新负责人只能提交核查，不能顶替旧留存。
export function openHandover(db, raw, at) {
  object(raw, 'open-handover',
    ['id', 'broker', 'operator', 'topic', 'outgoingPrincipal', 'incomingPrincipal',
      'outgoingDuty', 'incomingDuty', 'validityDays', 'graceDays']);
  const broker = id(raw.broker, 'broker');
  const handoverId = id(raw.id, 'id');
  const topic = name(raw.topic, 'topic');
  const operator = id(raw.operator, 'operator');
  const outgoingPrincipal = id(raw.outgoingPrincipal, 'outgoingPrincipal');
  const incomingPrincipal = id(raw.incomingPrincipal, 'incomingPrincipal');
  const outgoingDuty = id(raw.outgoingDuty, 'outgoingDuty');
  const incomingDuty = id(raw.incomingDuty, 'incomingDuty');
  const validityDays = integer(raw.validityDays, 1, 3650, 'validityDays');
  const graceDays = integer(raw.graceDays, 0, 3650, 'graceDays');
  need(graceDays <= validityDays, 'bad_grace', '旧值班组宽限期不得超过留存有效期');
  need(new Set([outgoingPrincipal, incomingPrincipal]).size === 2 &&
    new Set([outgoingDuty, incomingDuty]).size === 2, 'bad_parties', '交接双方必须不同');
  const policy = knownPolicy(db, at, at);
  need(policy.brokers.has(broker), 'unknown_broker', '代理未登记');
  for (const principal of [outgoingPrincipal, incomingPrincipal]) {
    const account = permittedPrincipal(policy, broker, principal);
    need(account, 'principal_scope', principal + ' 未获准接入该代理');
    need(account.publish.retained, 'retain_forbidden', principal + ' 没有留存发布资格');
  }
  for (const duty of [outgoingDuty, incomingDuty]) {
    const account = permittedPrincipal(policy, broker, duty);
    need(account && account.subscribe.retained, 'retained_read_forbidden', duty + ' 没有读取留存的值班资格');
  }
  const { cursor, state } = stateOf(db, broker);
  const current = handoverAt(state.handovers, topic);
  if (current && current.cancelledAt === null) {
    if (isPending(current)) {
      need(false, 'handover_open', '该主题已有未确认的交接，须先确认或撤销');
    }
    need(at > current.validUntil, 'handover_active', '该主题仍在交接有效期内，须到期后再登记新一轮交接');
  }
  need(!state.handovers.some((entry) => entry.id === handoverId), 'handover_exists', '交接编号已登记');
  const record = state.retained.get(topic);
  need(record, 'no_retained', '该主题当前没有可交接的留存记录');
  const entry = {
    id: handoverId, broker, topic, operator,
    outgoingPrincipal, incomingPrincipal, outgoingDuty, incomingDuty,
    validityDays, graceDays,
    openedAt: at, confirmedAt: null, confirmedBy: null, basis: null,
    validUntil: null, graceUntil: null, cancelledAt: null, cancelledBy: null,
    pinned: { offset: record.offset, digest: record.digest, principal: record.principal, at: record.at },
  };
  state.handovers.push(entry);
  db.saveCursor(broker, cursor.floor, cursor.at, saveState(state));
  const op = db.append('open-handover', handoverId, at, { raw });
  return { sequence: op.seq, id: handoverId, state: 'pending', topic, pinned: entry.pinned };
}

function locate(db, raw, at) {
  object(raw, 'handover', ['id', 'broker', 'operator'], ['basis']);
  const broker = id(raw.broker, 'broker');
  const handoverId = id(raw.id, 'id');
  const operator = id(raw.operator, 'operator');
  knownPolicy(db, at, at);
  const { cursor, state } = stateOf(db, broker);
  const index = state.handovers.findIndex((entry) => entry.id === handoverId);
  need(index >= 0, 'unknown_handover', '没有这份交接');
  return { broker, handoverId, operator, cursor, state, index, entry: state.handovers[index] };
}

// 凭正式交接依据确认：固定旧摘要、有效期与旧组宽限期，新负责人自此接管该用途。
export function confirmHandover(db, raw, at) {
  object(raw, 'confirm-handover', ['id', 'broker', 'operator', 'basis']);
  const located = locate(db, raw, at);
  const basis = str(raw.basis, 'basis');
  const { entry } = located;
  need(isPending(entry), 'handover_not_open', '只有待确认的交接可以确认');
  need(entry.operator !== located.operator, 'same_operator', '交接确认须由登记人以外的主管办理');
  const record = located.state.retained.get(entry.topic);
  need(record && record.offset === entry.pinned.offset && record.digest === entry.pinned.digest,
    'retained_changed', '承诺交接的旧留存已被改动，需重新登记交接');
  const day = 86_400_000;
  const validUntil = at + entry.validityDays * day;
  const graceUntil = at + entry.graceDays * day;
  const confirmed = {
    ...entry, confirmedAt: at, confirmedBy: located.operator, basis, validUntil, graceUntil,
  };
  located.state.handovers[located.index] = confirmed;
  db.saveCursor(located.broker, located.cursor.floor, located.cursor.at, saveState(located.state));
  const op = db.append('confirm-handover', located.handoverId, at,
    { raw, validUntil, graceUntil, pinned: entry.pinned });
  return {
    sequence: op.seq, id: located.handoverId, state: 'confirmed', basis,
    confirmedAt: iso(at), validUntil: iso(validUntil), graceUntil: iso(graceUntil),
    outgoingReadableUntil: iso(graceUntil), pinned: entry.pinned,
  };
}

// 撤销尚未确认的交接；已确认的交接只能通过新交接办理，不允许追溯撤销。
export function cancelHandover(db, raw, at) {
  const located = locate(db, raw, at);
  const { entry } = located;
  need(isPending(entry), 'handover_not_open', '只有待确认的交接可以撤销');
  located.state.handovers[located.index] = { ...entry, cancelledAt: at, cancelledBy: located.operator };
  db.saveCursor(located.broker, located.cursor.floor, located.cursor.at, saveState(located.state));
  const op = db.append('cancel-handover', located.handoverId, at, { raw });
  return { sequence: op.seq, id: located.handoverId, state: 'cancelled', cancelledAt: iso(at) };
}

function digestClass(entry, record) {
  if (isPending(entry)) {
    const matches = record && record.digest === entry.pinned.digest && record.offset === entry.pinned.offset;
    return {
      pinnedDigest: entry.pinned.digest, currentDigest: record?.digest ?? null,
      usable: matches, status: 'pending_basis', basis: null,
      reason: matches ? '等待正式交接依据' : '承诺留存已被改动，需重新登记',
    };
  }
  const basis = entry.basis;
  if (!record) return { pinnedDigest: entry.pinned.digest, currentDigest: null, usable: false, status: 'audit_only', basis, reason: '现行留存已不存在' };
  if (record.digest === entry.pinned.digest && record.offset === entry.pinned.offset) {
    return { pinnedDigest: entry.pinned.digest, currentDigest: record.digest, usable: true, status: 'continuing', basis, reason: null };
  }
  if (record.principal === entry.incomingPrincipal) {
    return { pinnedDigest: entry.pinned.digest, currentDigest: record.digest, usable: false, status: 'superseded', basis, reason: '已由新负责人的留存接替，旧摘要仅留审计' };
  }
  return { pinnedDigest: entry.pinned.digest, currentDigest: record.digest, usable: false, status: 'audit_only', basis, reason: '现行留存来自其他发布者，旧摘要仅留审计' };
}

function presentEntry(entry, record, at) {
  const status = entry.cancelledAt !== null ? 'cancelled'
    : isConfirmed(entry) ? (at > entry.validUntil ? 'expired' : 'confirmed')
      : 'pending_basis';
  const classification = entry.cancelledAt !== null ? null : digestClass(entry, record);
  return {
    id: entry.id, broker: entry.broker, topic: entry.topic, status,
    parties: {
      outgoingPrincipal: entry.outgoingPrincipal, incomingPrincipal: entry.incomingPrincipal,
      outgoingDuty: entry.outgoingDuty, incomingDuty: entry.incomingDuty,
    },
    openedAt: iso(entry.openedAt),
    confirmedAt: entry.confirmedAt ? iso(entry.confirmedAt) : null,
    cancelledAt: entry.cancelledAt ? iso(entry.cancelledAt) : null,
    basis: entry.basis, basisMissing: entry.confirmedAt === null && entry.cancelledAt === null,
    validUntil: entry.validUntil ? iso(entry.validUntil) : null,
    graceUntil: entry.graceUntil ? iso(entry.graceUntil) : null,
    outgoingReadableUntil: entry.graceUntil ? iso(entry.graceUntil) : null,
    pinned: entry.pinned, classification,
  };
}

// 查单份交接及其承接的旧留存摘要现状。
export function handoverRecord(db, raw, at) {
  object(raw, 'handover-record', ['id']);
  const handoverId = id(raw.id);
  let found = null;
  for (let after = 0, rows; (rows = db.page(after, 120, 'open-handover')).length;) {
    after = rows.at(-1).seq;
    const hit = rows.find((row) => row.body.raw.id === handoverId);
    if (hit) { found = hit.body.raw; break; }
  }
  need(found, 'unknown_handover', '没有这份交接');
  const broker = found.broker;
  const { state } = stateOf(db, broker);
  const entry = state.handovers.find((item) => item.id === handoverId);
  need(entry, 'unknown_handover', '交接投影缺失');
  return presentEntry(entry, state.retained.get(entry.topic), at);
}

// 主管视图：列出全部交接，标注可继续使用、仅留审计以及缺失的正式依据。
export function handoversView(db, raw, at) {
  object(raw, 'handovers', [], ['broker', 'topic', 'limit', 'after']);
  const limit = integer(raw.limit ?? 50, 1, 200, 'limit');
  const after = raw.after ?? '';
  if (after) need(typeof after === 'string' && after.length <= 64, 'bad_cursor', '交接查询游标无效');
  const brokerFilter = raw.broker === undefined ? null : id(raw.broker, 'broker');
  const topicFilter = raw.topic === undefined ? null : name(raw.topic, 'topic');
  knownPolicy(db, at, at);
  const brokers = brokerFilter ? [brokerFilter] : [...new Set([
    ...db.page(0, 5000, 'open-handover').map((row) => row.body.raw.broker),
  ])].sort(order);
  const all = [];
  for (const broker of brokers) {
    const { state } = stateOf(db, broker);
    for (const entry of state.handovers) {
      if (topicFilter && entry.topic !== topicFilter) continue;
      all.push(presentEntry(entry, state.retained.get(entry.topic), at));
    }
  }
  all.sort((a, b) => order(a.id, b.id));
  const items = all.filter((entry) => entry.id > after).slice(0, limit);
  const counts = {
    pendingBasis: all.filter((entry) => entry.basisMissing).length,
    continuing: all.filter((entry) => entry.classification?.status === 'continuing').length,
    auditOnly: all.filter((entry) => ['superseded', 'audit_only'].includes(entry.classification?.status)).length,
    expired: all.filter((entry) => entry.status === 'expired').length,
    cancelled: all.filter((entry) => entry.status === 'cancelled').length,
  };
  return { items, counts, next: items.length && all.length > limit ? items.at(-1).id : null };
}
