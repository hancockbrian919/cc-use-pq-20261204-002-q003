import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../service.mjs';
import { batch, connect, east, now, pub, sub, subscription, time } from '../examples/fixtures.mjs';

const topic = 'shed/a/alarm';
const grant = (allow = [], deny = [], retained = false, maxQos = 2) => ({ allow, deny, retained, maxQos });

// 同一主题先后两位发布者、两批值班组，均具留存资格；值班组允许读取留存。
function handoverPolicy(id = 'base', starts = 0) {
  return {
    id, effectiveFrom: time(starts),
    brokers: [
      { id: east, collectors: ['field-east', 'regional'], maxSessions: 12, maxRetained: 12 },
    ],
    principals: [
      { id: 'old-device', brokers: [east], maxFilters: 6, publish: grant([topic], [], true), subscribe: grant() },
      { id: 'new-device', brokers: [east], maxFilters: 6, publish: grant([topic], [], true), subscribe: grant() },
      { id: 'old-duty', brokers: [east], maxFilters: 6, publish: grant(),
        subscribe: grant(['shed/+/alarm'], [], true) },
      { id: 'new-duty', brokers: [east], maxFilters: 6, publish: grant(),
        subscribe: grant(['shed/+/alarm'], [], true) },
    ],
  };
}

function testStore(t) {
  const dir = mkdtempSync(join(tmpdir(), 'coldmq-handover-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, 'audit.sqlite');
  const invoke = (action, request, stamp) => run(file, action, request, now(stamp));
  invoke('initialize', handoverPolicy(), 0);
  return invoke;
}

const opening = {
  id: 'handoff-a', broker: east, operator: 'desk', topic,
  outgoingPrincipal: 'old-device', incomingPrincipal: 'new-device',
  outgoingDuty: 'old-duty', incomingDuty: 'new-duty',
  validityDays: 30, graceDays: 7,
};

function oldRetained(call) {
  const rows = [
    connect(1, 'old-sensor', 'old-device'),
    connect(2, 'old-watch', 'old-duty'),
    sub(3, 'old-watch', [subscription(topic, 1, true)]),
    connect(4, 'new-watch', 'new-duty'),
    sub(5, 'new-watch', [subscription(topic, 1, true)]),
    pub(6, 'old-sensor', topic, { retain: true }),
  ];
  return call('capture', batch('legacy-stream', rows), 6);
}

test('two publishers and two duty groups hand over asynchronously without exposing old alarms early', (t) => {
  const call = testStore(t);
  oldRetained(call);
  const initial = call('retained-usage', { broker: east }, 7).items[0];
  assert.equal(initial.publisher, 'old-device');
  assert.equal(initial.handover, null);

  // 1) 登记待确认交接：尚无正式依据，记录已固定旧摘要。
  const opened = call('open-handover', opening, 8);
  assert.equal(opened.state, 'pending');
  assert.equal(opened.pinned.offset, 6);
  const record = call('handover-record', { id: opening.id }, 9);
  assert.equal(record.status, 'pending_basis');
  assert.equal(record.basisMissing, true);

  // 2) 未确认时新负责人可提交新的观测供核查，但不能顶替已承诺的旧留存。
  const probe = call('capture', batch('new-observation', [
    connect(7, 'new-sensor', 'new-device'),
    pub(8, 'new-sensor', topic, { retain: false }),
    pub(9, 'new-sensor', topic, { retain: true }),
  ]), 10);
  assert.equal(probe.applied[1].state, 'accepted');
  assert.equal(probe.applied[2].state, 'denied');
  assert.equal(probe.applied[2].reason, 'handover_pending');
  assert.equal(call('retained-usage', { broker: east }, 11).items[0].publisher, 'old-device');

  // 3) 未确认前，新值班组订阅也收不到尚未接管的旧告警，旧值班组仍可在宽限安排内读取。
  const freshSub = call('capture', batch('new-duty-resub', [
    sub(10, 'new-watch', [subscription(topic, 1, true)]),
  ]), 12);
  assert.deepEqual(freshSub.applied[0].filters[0].retained, []);
  assert.equal(freshSub.applied[0].filters[0].withheld[0].reason, 'handover_pending');
  const oldSub = call('capture', batch('old-duty-resub', [
    sub(11, 'old-watch', [subscription(topic, 1, true)]),
  ]), 13);
  assert.equal(oldSub.applied[0].filters[0].retained[0].offset, 6);

  // 4) 旧负责人的迟到清除（事实发生在确认之前）仍然生效，新负责人不能趁机写入。
  const lateClear = call('capture', batch('late-clear', [
    pub(12, 'old-sensor', topic, { retain: true, bytes: 0 }, 14),
    pub(13, 'new-sensor', topic, { retain: true }, 15),
  ]), 16);
  assert.equal(lateClear.applied[0].retention, 'removed');
  assert.equal(lateClear.applied[1].reason, 'handover_pending');
  assert.equal(call('retained-usage', { broker: east }, 17).items.length, 0);

  // 旧留存被清后无法确认交接（承诺对象已不存在），只能撤销后重新登记。
  assert.throws(() => call('confirm-handover',
    { id: opening.id, broker: east, operator: 'manager', basis: 'doc-1' }, 18),
    { code: 'retained_changed' });
  call('cancel-handover', { id: opening.id, broker: east, operator: 'desk' }, 19);

  // 5) 重新登记并凭正式依据确认：有效期与旧组宽限期生效。
  call('capture', batch('restore', [pub(14, 'old-sensor', topic, { retain: true }, 20)]), 21);
  call('open-handover', { ...opening, id: 'handoff-b' }, 22);
  const confirmed = call('confirm-handover',
    { id: 'handoff-b', broker: east, operator: 'manager', basis: 'formal-deed-007' }, 23);
  assert.equal(confirmed.state, 'confirmed');
  assert.throws(() => call('confirm-handover',
    { id: 'handoff-b', broker: east, operator: 'manager', basis: 'x' }, 24),
    { code: 'handover_not_open' });
  assert.throws(() => call('cancel-handover',
    { id: 'handoff-b', broker: east, operator: 'desk' }, 24),
    { code: 'handover_not_open' });

  // 6) 确认后新负责人接替，旧负责人的清除来件迟到也不能误删新负责人确认的记录。
  const takeover = call('capture', batch('successor-store', [
    pub(15, 'new-sensor', topic, { retain: true }, 25),
    pub(16, 'old-sensor', topic, { retain: true, bytes: 0 }, 26),
  ]), 27);
  assert.equal(takeover.applied[0].retention, 'replaced');
  assert.equal(takeover.applied[1].state, 'denied');
  assert.equal(takeover.applied[1].reason, 'handover_transferred');
  const current = call('retained-usage', { broker: east }, 28).items[0];
  assert.equal(current.publisher, 'new-device');
  assert.equal(current.handover.status, 'confirmed');
  assert.equal(current.handover.basis, 'formal-deed-007');

  // 7) 接管与有效期共同决定再读资格：新值班组可收，旧值班组在宽限期内可继续核查。
  const afterConfirm = call('capture', batch('duty-after-confirm', [
    sub(17, 'new-watch', [subscription(topic, 1, true)], 29),
    sub(18, 'old-watch', [subscription(topic, 1, true)], 30),
  ]), 31);
  assert.equal(afterConfirm.applied[0].filters[0].retained[0].offset, 15);
  assert.equal(afterConfirm.applied[1].filters[0].retained[0].offset, 15);
  const usage = call('retained-usage', { broker: east }, 31).items[0];
  assert.deepEqual(usage.excludedByHandover, []);

  // 8) 主管视图：旧摘要已被接替仅留审计，正式依据齐备；确认前缺依据的交接单独可见。
  const view = call('handovers', { broker: east }, 32);
  const first = view.items.find(({ id }) => id === 'handoff-a');
  const second = view.items.find(({ id }) => id === 'handoff-b');
  assert.equal(first.status, 'cancelled');
  assert.equal(second.classification.status, 'superseded');
  assert.equal(second.classification.usable, false);
  assert.equal(second.basis, 'formal-deed-007');
  assert.equal(view.counts.auditOnly, 1);
  assert.equal(view.counts.pendingBasis, 0);
  assert.equal(call('verify', {}, 33).sequence, call('audit', { limit: 1 }, 33).head.sequence);
});

test('grace window and validity window gate retained reads for the two duty groups', (t) => {
  const call = testStore(t);
  oldRetained(call);
  call('open-handover', opening, 8);
  // 确认时刻为第 10 天；宽限 7 天，有效 30 天。
  call('confirm-handover',
    { id: opening.id, broker: east, operator: 'manager', basis: 'formal-deed-008' },
    10 * 86400);

  const withinGrace = call('capture', batch('grace-read', [
    sub(7, 'old-watch', [subscription(topic, 1, true)], 16 * 86400),
    sub(8, 'new-watch', [subscription(topic, 1, true)], 16 * 86400),
  ]), 16 * 86400);
  assert.equal(withinGrace.applied[0].filters[0].retained[0].offset, 6);
  assert.equal(withinGrace.applied[1].filters[0].retained[0].offset, 6);

  const afterGrace = call('capture', batch('grace-ended', [
    sub(9, 'old-watch', [subscription(topic, 1, true)], 18 * 86400),
  ]), 18 * 86400);
  assert.deepEqual(afterGrace.applied[0].filters[0].retained, []);
  assert.equal(afterGrace.applied[0].filters[0].withheld[0].reason, 'handover_grace_ended');

  const expired = call('retained-usage', { broker: east }, 41 * 86400).items[0];
  assert.equal(expired.state, 'expired');
  assert.equal(expired.eligibleIfResubscribed.length, 0);
  const expiredSub = call('capture', batch('expired-read', [
    sub(10, 'new-watch', [subscription(topic, 1, true)], 41 * 86400),
  ]), 41 * 86400);
  assert.deepEqual(expiredSub.applied[0].filters[0].retained, []);
  assert.equal(expiredSub.applied[0].filters[0].withheld[0].reason, 'retained_expired');

  const record = call('handover-record', { id: opening.id }, 41 * 86400);
  assert.equal(record.status, 'expired');
  assert.equal(record.classification.status, 'continuing');
  assert.equal(record.classification.usable, true);
});

test('handover registration validates parties, windows and a still-active prior handover', (t) => {
  const call = testStore(t);
  oldRetained(call);
  assert.throws(() => call('open-handover', { ...opening, graceDays: 31 }, 8), { code: 'bad_grace' });
  assert.throws(() => call('open-handover', { ...opening, incomingPrincipal: 'old-device' }, 8),
    { code: 'bad_parties' });
  call('open-handover', opening, 8);
  assert.throws(() => call('open-handover', { ...opening, id: 'dup' }, 9), { code: 'handover_open' });
  call('confirm-handover',
    { id: opening.id, broker: east, operator: 'manager', basis: 'formal-deed-x' }, 10);
  // 已确认且仍在有效期内时，同主题不能再开新一轮交接。
  assert.throws(() => call('open-handover', { ...opening, id: 'later' }, 11), { code: 'handover_active' });
  // 确认必须由登记人以外的主管办理。
  const call2 = testStore(t);
  oldRetained(call2);
  call2('open-handover', opening, 8);
  assert.throws(() => call2('confirm-handover',
    { id: opening.id, broker: east, operator: 'desk', basis: 'd' }, 9), { code: 'same_operator' });
});

test('a late clear arriving after confirmation cannot delete the confirmed successor record', (t) => {
  const call = testStore(t);
  oldRetained(call);
  call('open-handover', opening, 8);
  call('confirm-handover',
    { id: opening.id, broker: east, operator: 'manager', basis: 'formal-deed-009' }, 9);
  // 新负责人先写入接替留存（offset 7），旧负责人的清除事实迟到（offset 8）。
  const interleaved = call('capture', batch('interleaved', [
    connect(7, 'new-sensor', 'new-device'),
    pub(8, 'new-sensor', topic, { retain: true }, 10),
    pub(9, 'old-sensor', topic, { retain: true, bytes: 0 }, 11),
  ]), 12);
  assert.equal(interleaved.applied[1].retention, 'replaced');
  assert.equal(interleaved.applied[2].reason, 'handover_transferred');
  const stillThere = call('retained-usage', { broker: east }, 13).items[0];
  assert.equal(stillThere.publisher, 'new-device');
  assert.equal(stillThere.offset, 8);

  const record = call('handover-record', { id: opening.id }, 14);
  assert.equal(record.classification.status, 'superseded');
  assert.equal(record.pinned.digest, record.classification.pinnedDigest);
  assert.notEqual(record.pinned.digest, record.classification.currentDigest);
});
