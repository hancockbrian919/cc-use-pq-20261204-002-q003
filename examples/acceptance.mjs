import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { alarm, batch, east, established, policy, pub, time } from './fixtures.mjs';

const dir = mkdtempSync(join(tmpdir(), 'coldmq-case-'));
const mainPath = join(dir, 'audit.sqlite');
const handoverPath = join(dir, 'handover.sqlite');
const observed = [{ session: 'operator', qos: 1 }, { session: 'viewer', qos: 1 }];

function callAt(file) {
  return (command, input, seconds) => {
    const answer = spawnSync(process.execPath, ['--disable-warning=ExperimentalWarning', 'bin/coldmq.mjs',
      '--db', file, '--at', time(seconds), command], { input: JSON.stringify(input), encoding: 'utf8', timeout: 5000 });
    if (answer.status !== 0) throw new Error(command + ' ' + (answer.stderr || answer.error));
    return JSON.parse(answer.stdout);
  };
}

const call = callAt(mainPath);
const handCall = callAt(handoverPath);

function digestOf(label) {
  return createHash('sha256').update(label).digest('hex');
}

function frame(offset, kind, data, at = offset) {
  return { offset, at: time(at), kind, data };
}

try {
  call('initialize', policy(), 0);
  call('capture', batch('first-seen', [pub(6, 'sensor', alarm, { retain: true, observed: [observed[0]] })]), 6);
  const gap = call('status', { broker: east }, 7);
  assert.equal(gap.state, 'awaiting_gap');
  assert.deepEqual(gap.missing, [{ from: 1, to: 5 }]);
  const settled = call('capture', batch('earlier', established()), 8);
  assert.equal(settled.through, 6);
  const absent = settled.applied.at(-1).comparison.omitted;
  assert.deepEqual(absent, ['viewer']);
  call('open-case', { id: 'delivery-check', broker: east, offset: 6, operator: 'desk', owner: 'reviewer' }, 9);
  call('capture', batch('clean', [pub(7, 'sensor', alarm, { observed }, 10)]), 10);
  const recovered = call('resolve-case', { id: 'delivery-check', operator: 'reviewer', decision: 'recovered',
    offset: 7, note: '复核同一告警的新投递' }, 11);
  assert.equal(recovered.confirmed.offset, 7);

  const revised = policy('next', 15);
  revised.principals[0].publish.retained = false;
  const preview = call('propose', { id: 'retain-change', operator: 'desk', expected: 'base', next: revised }, 12);
  call('review', { id: 'retain-change', operator: 'reviewer', digest: preview.digest, decision: 'approve' }, 13);
  const held = call('status', { broker: east }, 15);
  assert.equal(held.retained.held[0].offset, 6);
  const archive = call('broker-history', { broker: east, asOf: time(11) }, 15);
  assert.equal(archive.result.retained.entries[0].offset, 6);
  const check = call('verify', {}, 15);
  assert.equal(check.sequence, 8);

  // 留存交接：同一主题先后两位发布者、两批值班组，清除与接替交错的现行留存查询（独立库）。
  const handoverTopic = 'shed/c/alarm';
  const handoverPolicy = {
    id: 'handover-base', effectiveFrom: time(0),
    brokers: [{ id: east, collectors: ['field-east', 'regional'], maxSessions: 12, maxRetained: 12 }],
    principals: [
      { id: 'old-device', brokers: [east], maxFilters: 6,
        publish: { allow: [handoverTopic], deny: [], retained: true, maxQos: 2 }, subscribe: { allow: [], deny: [], retained: false, maxQos: 2 } },
      { id: 'new-device', brokers: [east], maxFilters: 6,
        publish: { allow: [handoverTopic], deny: [], retained: true, maxQos: 2 }, subscribe: { allow: [], deny: [], retained: false, maxQos: 2 } },
      { id: 'old-duty', brokers: [east], maxFilters: 6,
        publish: { allow: [], deny: [], retained: false, maxQos: 2 }, subscribe: { allow: ['shed/+/alarm'], deny: [], retained: true, maxQos: 2 } },
      { id: 'new-duty', brokers: [east], maxFilters: 6,
        publish: { allow: [], deny: [], retained: false, maxQos: 2 }, subscribe: { allow: ['shed/+/alarm'], deny: [], retained: true, maxQos: 2 } },
    ],
  };
  handCall('initialize', handoverPolicy, 0);

  handCall('capture', batch('handover-legacy', [
    frame(1, 'connect', { session: 'old-sensor', principal: 'old-device' }, 1),
    frame(2, 'connect', { session: 'old-watch', principal: 'old-duty' }, 2),
    frame(3, 'subscribe', { session: 'old-watch', entries: [{ filter: handoverTopic, qos: 1, receiveRetained: true }] }, 3),
    frame(4, 'connect', { session: 'new-watch', principal: 'new-duty' }, 4),
    frame(5, 'subscribe', { session: 'new-watch', entries: [{ filter: handoverTopic, qos: 1, receiveRetained: true }] }, 5),
    frame(6, 'publish', { session: 'old-sensor', topic: handoverTopic, qos: 1, retain: true, bytes: 24, digest: digestOf('legacy-retained') }, 6),
  ]), 7);
  handCall('open-handover', {
    id: 'handover-c', broker: east, operator: 'desk', topic: handoverTopic,
    outgoingPrincipal: 'old-device', incomingPrincipal: 'new-device',
    outgoingDuty: 'old-duty', incomingDuty: 'new-duty', validityDays: 30, graceDays: 7,
  }, 8);
  // 未确认：新负责人可提交观测，但留存顶替被拒；新值班组订阅不接收旧告警。
  const pending = handCall('capture', batch('handover-pending', [
    frame(7, 'connect', { session: 'new-sensor', principal: 'new-device' }, 9),
    frame(8, 'publish', { session: 'new-sensor', topic: handoverTopic, qos: 1, retain: false, bytes: 24, digest: digestOf('probe') }, 10),
    frame(9, 'publish', { session: 'new-sensor', topic: handoverTopic, qos: 1, retain: true, bytes: 24, digest: digestOf('too-soon') }, 11),
    frame(10, 'subscribe', { session: 'new-watch', entries: [{ filter: handoverTopic, qos: 1, receiveRetained: true }] }, 12),
  ]), 13);
  assert.equal(pending.applied[1].state, 'accepted');
  assert.equal(pending.applied[2].reason, 'handover_pending');
  assert.equal(pending.applied[3].filters[0].withheld[0].reason, 'handover_pending');
  const pendingView = handCall('handovers', { broker: east }, 14);
  assert.equal(pendingView.counts.pendingBasis, 1);

  handCall('confirm-handover', { id: 'handover-c', broker: east, operator: 'manager', basis: 'formal-deed-010' }, 15);
  // 确认后：新负责人接替；旧负责人迟到的清除不能误删已确认的新留存。
  const transfer = handCall('capture', batch('handover-transfer', [
    frame(11, 'publish', { session: 'new-sensor', topic: handoverTopic, qos: 1, retain: true, bytes: 24, digest: digestOf('successor') }, 16),
    frame(12, 'publish', { session: 'old-sensor', topic: handoverTopic, qos: 1, retain: true, bytes: 0 }, 17),
  ]), 18);
  assert.equal(transfer.applied[0].retention, 'replaced');
  assert.equal(transfer.applied[1].reason, 'handover_transferred');
  const current = handCall('retained-usage', { broker: east, filter: handoverTopic }, 19).items[0];
  assert.equal(current.publisher, 'new-device');
  assert.equal(current.state, 'available');
  const record = handCall('handover-record', { id: 'handover-c' }, 20);
  assert.equal(record.classification.status, 'superseded');
  assert.equal(record.basis, 'formal-deed-010');
  const board = handCall('handovers', { broker: east }, 21);
  assert.equal(board.counts.auditOnly, 1);
  const verified = handCall('verify', {}, 22);
  console.log(JSON.stringify({ gap: gap.state, released: settled.through, discrepancy: absent[0],
    recovered: recovered.decision, held: held.retained.held.length, verified: check.sequence,
    handoverBasis: record.basis, handoverAuditOnly: board.counts.auditOnly,
    handoverReplay: verified.sequence }));
} finally {
  rmSync(dir, { recursive: true, force: true });
}
