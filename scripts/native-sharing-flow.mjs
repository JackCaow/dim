import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createCipheriv, createDecipheriv, createHash, createHmac, createPrivateKey, createPublicKey, diffieHellman, generateKeyPairSync, hkdfSync, randomBytes, randomUUID, X509Certificate } from 'node:crypto';
import tls from 'node:tls';
import { on, once } from 'node:events';
import { chmod, copyFile, mkdir, mkdtemp, readFile, readdir, realpath, rename, rm, writeFile } from 'node:fs/promises';
import { rpc } from './tui-tmux/native-rpc.mjs';
import { createConnection, createServer } from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

const windows = process.platform === 'win32';
const suffix = windows ? '.exe' : '';
const debug = path.resolve(process.env.CARGO_TARGET_DIR || 'target', 'debug');
const cli = path.resolve(process.env.DIM_SHARING_TEST_CLI || path.join(debug, 'dimcode' + suffix));
const helper = path.join(path.dirname(cli), 'dim-sharing' + suffix);
const fixture = path.join(debug, 'examples', 'sharing-shutdown-fixture' + suffix);
const model = path.resolve(import.meta.dirname, '../crates/dim-agent-aimux/examples/offline.json');

async function environment(t) {
  const temp = await mkdtemp(path.join(os.tmpdir(), 'dim-net-'));
  const a = path.join(temp, 'a'), b = path.join(temp, 'b'), tmp = path.join(temp, 'tmp');
  const env = { ...process.env, HOME: temp, TMPDIR: tmp, DIMCODE_HOME: b, DIMCODE_UPDATE_CHECK: '0', DIMCODE_SHARING_LISTEN: '127.0.0.1:0' };
  const children = new Set();
  function start(args, program = cli, extraEnv) {
    const child = spawn(program, args, { env: { ...env, ...extraEnv }, cwd: temp, stdio: 'pipe' });
    children.add(child);
    child.on('close', () => children.delete(child));
    return child;
  }
  async function run(args, input = '', program = cli, extraEnv) {
    const child = start(args, program, extraEnv), out = [], err = [];
    child.stdout.on('data', chunk => out.push(chunk));
    child.stderr.on('data', chunk => err.push(chunk));
    child.stdin.end(input);
    const [code] = await once(child, 'close');
    return { code, out: Buffer.concat(out).toString(), err: Buffer.concat(err).toString() };
  }
  t.after(async () => {
    for (const child of children) child.kill();
    await Promise.allSettled([...children].map(child => once(child, 'close')));
    await rm(temp, { recursive: true, force: true });
  });
  await mkdir(tmp, { mode: 0o700 });
  return { temp, a, b, tmp, env, start, run };
}

async function rejectDifferentComputer(start, home, address, code) {
  const child = start(['--home', path.join(home, 'rust'), 'tunnel', address], helper);
  let diagnostic = '';
  child.stderr.on('data', data => { diagnostic += data; });
  const closed = once(child, 'close');
  child.stdin.write(JSON.stringify({identity: 'A'.repeat(32), code, remember: true}) + '\n');
  const [exit] = await closed;
  assert.notEqual(exit, 0);
  assert.match(diagnostic, /pin-mismatch/);
}

async function verifyBoundEnrollment(port, ca, secret, issuer) {
  const csr = Buffer.from('MH8wMwIBADAAMCowBQYDK2VwAyEAcAjCjkBjL5AeQ2XZaTzFlhTrUKOriSL0KQBHna/Zhn+gADAFBgMrZXADQQCOPTs/S2+hwKe4c+K9VxSI+f2K1ImTwM6KYtpvjmDNj2GMOScRfBCntZLnQyEt75tjJw43C3d3PVC26sKCzeQN', 'base64');
  const sockets = [];
  async function open() {
    const socket = tls.connect({ host: '127.0.0.1', port, ca, minVersion: 'TLSv1.3',
      servername: new X509Certificate(ca).subjectAltName.slice(4) });
    sockets.push(socket);
    await once(socket, 'secureConnect');
    const binding = socket.exportKeyingMaterial(32, 'EXPORTER-Channel-Binding', Buffer.alloc(0));
    const proof = createHmac('sha256', secret).update('Dim LAN enrollment v1\0').update(binding).update(csr).digest('base64');
    return { socket, proof };
  }
  async function enroll({ socket, proof }) {
    const body = Buffer.from(JSON.stringify({ operation: 'enroll-bound-v1', csr: csr.toString('base64'), proof }));
    const header = Buffer.alloc(4);
    header.writeUInt32BE(body.length);
    socket.write(Buffer.concat([header, body]));
    let reply = Buffer.alloc(0);
    for await (const chunk of socket) {
      reply = Buffer.concat([reply, chunk]);
      if (reply.length >= 4 && reply.length === 4 + reply.readUInt32BE(0)) return JSON.parse(reply.subarray(4));
    }
    assert.fail('registration closed before the response');
  }
  try {
    const [first, concurrent] = await Promise.all([open(), open()]);
    assert.notEqual(first.proof, concurrent.proof);
    for (const reply of await Promise.all([enroll(first), enroll(concurrent)])) {
      assert.ok(new X509Certificate(Buffer.from(reply.certificate, 'base64')).verify(issuer.publicKey));
    }
    const fresh = await open();
    assert.notEqual(first.proof, fresh.proof);
    assert.notEqual(concurrent.proof, fresh.proof);
    assert.deepEqual(await enroll({ socket: fresh.socket, proof: first.proof }), { error: 'admission-denied' });
  } finally {
    for (const socket of sockets) socket.destroy();
  }
}

async function verifyUpload(proxy, second, sessionId) {
  const upload = 'native.uploadSessionFile';
  assert.ok(second.hello.features.includes(upload));
  const bytes = Buffer.alloc(16 * 1024 * 1024);
  for (let offset = 0; offset < bytes.length; offset++) bytes[offset] = offset % 251;
  const header = {sessionId, name: '记录 1.bin', byteLength: bytes.length, image: false};
  const refused = await rpc(proxy);
  const tooLarge = await refused.call(upload, {...header, byteLength: bytes.length + 1});
  assert.equal(tooLarge.error.data.appError, 'attachment_too_large');
  refused.stream.destroy();
  const short = await rpc(proxy);
  const shortReady = short.receive(message => message.method === upload + '.ready');
  short.stream.write(JSON.stringify({jsonrpc: '2.0', id: 2, method: upload, params: header}) + '\n');
  await shortReady;
  short.stream.end(bytes.subarray(0, 100));
  const partial = await short.receive(message => message.id === 2);
  assert.equal(partial.error.code, -32602);
  assert.match(partial.error.message, /ended before the declared length/);
  short.stream.destroy();
  const binary = await rpc(proxy);
  const admitted = binary.receive(message => message.method === upload + '.ready');
  binary.stream.write(JSON.stringify({jsonrpc: '2.0', id: 2, method: upload, params: header}) + '\n');
  await admitted;
  binary.stream.write(bytes.subarray(0, 17));
  assert.ok((await second.call('session.active', {})).result.some(s => s.sessionId === sessionId));
  binary.stream.write(bytes.subarray(17));
  const receipt = await binary.receive(message => message.id === 2);
  assert.ok(receipt.result, JSON.stringify(receipt.error));
  assert.equal(receipt.result.bytes, bytes.length);
  assert.deepEqual(await readFile(receipt.result.path), bytes);
  binary.stream.destroy();
}

test('a remembered shared link carries independent native streams, large frames and revocation', { skip: windows, timeout: 90_000 }, async (t) => {
  const { temp, a, b, env, start, run } = await environment(t);
  for (const flag of ['--help', '--version']) {
    const local = await run([flag]);
    const targeted = await run(['--target', '127.0.0.1:1', flag]);
    assert.deepEqual(targeted, local);
  }
  const target = path.join(b, 'rust', 'daemon.sock');
  async function share(...args) {
    const result = await run(['--home', b, '--model-config', model, 'share', ...args]);
    assert.equal(result.code, 0, result.err);
    return JSON.parse(result.out);
  }
  await mkdir(path.dirname(target), { recursive: true, mode: 0o700 });
  await chmod(path.dirname(target), 0o700);
  const staging = path.join(path.dirname(target), 'dimcode.sqlite.web-uploads');
  const abandoned = path.join(staging, 'upload-abandoned');
  await mkdir(abandoned, {recursive: true, mode: 0o700});
  await writeFile(path.join(abandoned, 'upload'), 'partial upload');
  const disabled = await run(['--home', a, 'share', 'disable']);
  assert.equal(disabled.code, 0, disabled.err);
  assert.equal(JSON.parse(disabled.out).enabled, false);
  await assert.rejects(readFile(path.join(a, 'rust', 'daemon.sock')), { code: 'ENOENT' });
  const replacement = path.join(temp, 'sharing-helper');
  await writeFile(replacement, '', { mode: 0o600 });
  env.DIM_TEST_SHARING_HELPER = helper;
  const server = start(['app-server', '--sharing-helper', replacement, '--home', path.dirname(target), '--model-config', model, '--no-ws', '--unix', target]);
  const diagnostics = createInterface({ input: server.stderr })[Symbol.asyncIterator]();
  async function waitForDiagnostic(message) {
    for (;;) {
      const { value, done } = await diagnostics.next();
      assert.ok(!done, 'the sharing supervisor stopped before ' + message);
      if (value.includes(message)) return;
    }
  }
  await Promise.all([once(server.stdout, 'data'), waitForDiagnostic('Remote sharing could not start')]);
  const direct = await rpc(target);
  t.after(() => direct.stream.destroy());
  await writeFile(replacement, [
    '#!/bin/sh', 'if [ ! -e "$2/restart-check" ]; then',
    '  touch "$2/restart-check"', '  exit 1', 'fi',
    'echo $$ > "$2/sharing-supervisor.pid"', 'echo "starting repaired helper" >&2', 'exec "$DIM_TEST_SHARING_HELPER" "$@"', '',
  ].join('\n'));
  await chmod(replacement, 0o700);
  await waitForDiagnostic('starting repaired helper');
  assert.equal((await share('status')).enabled, false);
  const enabled = await share('enable');
  const { name, addresses: [address], types } = enabled;
  assert.ok(!('token' in enabled) && !('code' in enabled));
  const issue = async () => (await share('pair-code')).code;
  const code = await issue();
  assert.match(code, /^[0-9A-HJKMNP-TV-Z]{4}(-[0-9A-HJKMNP-TV-Z]{4}){3}$/);
  const {port, terminalPort} = types[0].config;
  assert.equal(port, Number(address.split(':').at(-1)));
  assert.ok(terminalPort > 0 && terminalPort !== port);
  assert.deepEqual(types[0], {id: 'lan', state: 'ready', routes: [address], config: {port, terminalPort}});
  assert.equal(types[1].id, 'tailscale');
  const runtime = path.join(b, 'rust', 'sharing', 'lan-runtime');
  const listener = (await readdir(runtime)).find(name => name.startsWith('listener-'));
  const ca = await readFile(path.join(runtime, listener, 'cert.pem'));
  const anonymous = tls.connect({host: '127.0.0.1', port: terminalPort, ca,
    servername: new X509Certificate(ca).subjectAltName.slice(4), ALPNProtocols: ['rutis-admit/1']});
  const [tlsError] = await once(anonymous, 'error');
  assert.match(tlsError.message, /certificate required|bad certificate/i);

  const clientDir = path.join(a, 'rust', 'sharing');
  const retired = path.join(clientDir, 'known.json');
  const knownFile = path.join(clientDir, 'devices.json');
  const legacyPin = 'A'.repeat(32);
  await mkdir(clientDir, { recursive: true, mode: 0o700 });
  await writeFile(retired, JSON.stringify({
    tokens: { [legacyPin]: { name, token: "retired" } }, routes: { [address]: legacyPin },
  }), { mode: 0o600 });
  const discovered = await run(['--home', a, 'share', 'discover']);
  assert.equal(discovered.code, 0, discovered.err);
  assert.deepEqual(JSON.parse(discovered.out).filter(device => device.verified), []);
  await assert.rejects(readFile(retired), { code: 'ENOENT' });
  const clientArgs = ['--home', a, 'share', 'connect', address];
  const unpaired = await run([...clientArgs, '--', 'mcp', 'list'], 'incorrect\n');
  assert.notEqual(unpaired.code, 0);
  assert.match(unpaired.err, /Pairing code: /);
  await assert.rejects(readFile(knownFile), { code: 'ENOENT' });
  await rejectDifferentComputer(start, a, address, code);
  await assert.rejects(readFile(knownFile), { code: 'ENOENT' });

  const hold = start(['--home', path.join(a, 'rust'), 'tunnel', address], helper);
  let tunnelError = '';
  hold.stderr.on('data', chunk => { tunnelError += chunk; });
  const ready = createInterface({ input: hold.stdout })[Symbol.asyncIterator]();
  hold.stdin.write(JSON.stringify({ code, remember: true }) + '\n');
  const { value, done } = await ready.next();
  assert.equal(done, false, tunnelError || 'the authenticated tunnel reports its private endpoint');
  assert.ok(JSON.parse(value).endpoint, value);
  const { endpoint: proxy, identity: pin } = JSON.parse(value);
  const paired = JSON.parse(await readFile(knownFile, 'utf8'));
  const clientCert = paired.devices[pin].certificate;
  const leaf = new X509Certificate(Buffer.from(clientCert.leaf, 'base64'));
  const issuer = new X509Certificate(Buffer.from(clientCert.issuer, 'base64'));
  assert.ok(leaf.verify(issuer.publicKey), 'the enrolled client certificate is signed by the sharing authority');
  assert.equal(paired.version, 3);
  assert.ok(!JSON.stringify(paired).includes(code));
  const savedSecret = paired.devices[pin].credential.secret;
  await verifyBoundEnrollment(port, ca, Buffer.from(savedSecret, 'base64'), issuer);
  paired.devices[pin].credential.secret = Buffer.alloc(24).toString('base64');
  delete paired.devices[pin].certificate;
  await writeFile(knownFile, JSON.stringify(paired));
  const invalidEnrollment = await run([...clientArgs, '--', 'mcp', 'list']);
  assert.notEqual(invalidEnrollment.code, 0);
  assert.match(invalidEnrollment.err, /admission-denied/);
  assert.equal(invalidEnrollment.out, '');
  assert.equal(await readFile(knownFile, 'utf8'), JSON.stringify(paired));
  paired.devices[pin].certificate = clientCert;
  await writeFile(knownFile, JSON.stringify(paired));
  const certOnly = await run([...clientArgs, '--no-remember', '--', 'mcp', 'list']);
  assert.equal(certOnly.code, 0, certOnly.err);
  paired.devices[pin].credential.secret = savedSecret;
  await writeFile(knownFile, JSON.stringify(paired));
  const sharingDir = path.join(b, 'rust', 'sharing');
  const settingsFile = path.join(sharingDir, 'sharing.json');
  const originalSettings = await readFile(settingsFile, 'utf8');
  const supervisor = Number(await readFile(path.join(b, 'rust', 'sharing-supervisor.pid'), 'utf8'));
  const setSettings = async contents => {
    await writeFile(settingsFile + '.new', contents, {mode: 0o600});
    await rename(settingsFile + '.new', settingsFile);
  };
  process.kill(supervisor, 'SIGSTOP');
  try {
    await setSettings(JSON.stringify({...JSON.parse(originalSettings), enabled: false}));
    const disabled = await run([...clientArgs, '--', 'mcp', 'list']);
    assert.notEqual(disabled.code, 0);
    assert.match(disabled.err, /sharing-disabled/);
    assert.equal(disabled.out, '');
    assert.equal(await readFile(knownFile, 'utf8'), JSON.stringify(paired));
    const cert = `-----BEGIN CERTIFICATE-----\n${clientCert.leaf}\n-----END CERTIFICATE-----`;
    const key = createPrivateKey({key: {...leaf.publicKey.export({format: 'jwk'}),
      d: Buffer.from(clientCert.seed, 'base64').toString('base64url')}, format: 'jwk'});
    const directBusiness = tls.connect({host: '127.0.0.1', port: terminalPort, ca, cert,
      key: key.export({format: 'pem', type: 'pkcs8'}), servername: new X509Certificate(ca).subjectAltName.slice(4),
      ALPNProtocols: ['rutis-admit/1']});
    await assert.rejects(once(directBusiness, 'secureConnect'));
  } finally {
    try { await setSettings(originalSettings); } finally { process.kill(supervisor, 'SIGCONT'); }
  }
  const guest = path.join(temp, 'guest');
  const replay = await run(['--home', guest, 'share', 'connect', address, '--', 'mcp', 'list'], code + '\n');
  assert.notEqual(replay.code, 0);
  assert.match(replay.err, /invalid or expired/i);
  const guestCommand = await run(['--home', guest, 'share', 'connect', address, '--no-remember', '--', 'mcp', 'list'], (await issue()) + '\n');
  assert.equal(guestCommand.code, 0, guestCommand.err);
  await assert.rejects(readFile(path.join(guest, 'rust', 'sharing', 'devices.json')), { code: 'ENOENT' });
  const first = await rpc(proxy), second = await rpc(proxy);
  t.after(() => { first.stream.destroy(); second.stream.destroy(); });
  const database = path.join(temp, 'keyboard.sqlite');
  const localOutput = path.join(temp, 'timeline.json');
  await writeFile(database, 'local fixture');
  for (const args of [
    ['daemon', 'vacuum', '--database', database], ['export', 'fixture-session', '--database', database, '--output', localOutput],
    ['migration', 'list'], ['update'], ['web', 'install'], ['share', 'enable'], ['--fullscreen', 'default'],
  ]) {
    const refused = await run([...clientArgs, '--', ...args]);
    assert.notEqual(refused.code, 0);
    assert.match(refused.err, /unavailable through a shared connection/, args.join(' '));
  }
  assert.equal(await readFile(database, 'utf8'), 'local fixture');
  for (const file of [localOutput, path.join(a, 'config.json'), path.join(a, 'rust', 'daemon.sock')]) {
    await assert.rejects(readFile(file), { code: 'ENOENT' });
  }
  assert.equal(first.hello.instanceId, direct.hello.instanceId);
  assert.deepEqual(first.hello.features, direct.hello.features);
  for (let attempt = 0; attempt < 50; attempt++) {
    const { result } = await direct.call('mcp.catalog', {});
    if (result.userApplication.appliedRevision === result.userRevision && result.pluginApplication.appliedRevision) break;
    await delay(50);
  }
  for (const [method, params] of [['mcp.catalog', {}], ['plugin.list', {}], ['sharing.absent', {}]]) {
    const { id: _local, ...local } = await direct.call(method, params);
    const { id: _remote, ...remote } = await first.call(method, params);
    assert.deepEqual(remote, local);
  }
  const folder = path.join(temp, 'remote-only');
  await mkdir(folder);
  for (const dir of ['vendor', 'target', '.hidden']) await mkdir(path.join(folder, dir));
  const file = path.join(folder, 'readme.txt');
  await writeFile(file, 'file');
  const directories = await first.call('workspace.files.directories', { path: folder });
  assert.deepEqual(directories.result.directories.map(dir => dir.name), ['target', 'vendor']);
  assert.ok((await first.call('workspace.files.directories', { path: file })).error);
  assert.deepEqual((await first.call('session.active', {})).result, []);
  const { result: session } = await direct.call('session.create', { cwd: temp });
  assert.equal((await first.call('session.attach', { sessionId: session.sessionId })).result.sessionId, session.sessionId);
  const {sessionId} = session;
  assert.ok(!(await readdir(staging)).includes('upload-abandoned'), 'startup cleaned a previous interrupted reception');
  const complete = await second.call('workspace.files.complete', {cwd: folder, query: 'readme'});
  assert.deepEqual(complete.result.candidates.map(({insertText, absolutePath, dir, image}) =>
    [insertText, absolutePath, dir, image]), [['readme.txt', await realpath(file), false, false]]);
  await verifyUpload(proxy, second, sessionId);
  const active = (await second.call('session.active', {})).result;
  assert.deepEqual(active.map(s => [s.sessionId, s.cwd, s.running]), [[session.sessionId, await realpath(temp), false]]);
  const notice = first.receive(message => message.method === 'session.event' && message.params.sessionId === session.sessionId);
  assert.ok((await direct.call('session.submit', { sessionId: session.sessionId, text: 'Hello' })).result);
  await notice;
  const catalog = await second.call('session.catalog', { limit: 20, withPreview: true });
  assert.ok(
    catalog.result.sessions.some(row => row.sessionId === session.sessionId),
    'the shared entry serves the catalog the computer picker reads',
  );
  first.stream.destroy();
  const large = { key: 'x'.repeat(1024 * 1024) };
  const expected = await direct.call('sharing.absent', large);
  const actual = await second.call('sharing.absent', large);
  assert.deepEqual(actual.error, expected.error);
  const heldBin = path.join(temp, 'held-bin');
  await mkdir(heldBin);
  const heldHelper = path.join(heldBin, 'dim-sharing');
  await copyFile(helper, heldHelper);
  await writeFile(path.join(heldBin, 'dim-terminal-transport'), [
    '#!/bin/sh',
    'if [ "$1" = link ] && grep -q "go:link-tcp-dial" "$2" && grep -q "go:dim-terminal-sessions" "$2"; then',
    '  touch "$DIM_TEST_STAGE/dialing"',
    '  for i in $(seq 1 200); do [ -f "$DIM_TEST_STAGE/resume" ] && break; sleep 0.05; done',
    '  [ -f "$DIM_TEST_STAGE/drop" ] && exit 1',
    'fi',
    'exec "$DIM_TEST_TRANSPORT" "$@"', '',
  ].join('\n'), {mode: 0o700});
  async function holdBusinessDial() {
    const pairingCode = await issue();
    const stage = await mkdtemp(path.join(temp, 'handoff-'));
    const saved = await readFile(knownFile, 'utf8');
    let completed;
    const pending = run(['--home', path.join(a, 'rust'), 'connect', address, '--pair', '--', 'mcp', 'list'],
      pairingCode + '\n', heldHelper, {DIM_TEST_STAGE: stage, DIM_TEST_TRANSPORT: path.join(path.dirname(helper), 'dim-terminal-transport')})
      .then(result => (completed = result));
    while (!(await readdir(stage)).includes('dialing')) {
      assert.ok(!completed, completed?.err || 'connection ended before the business dial');
      await delay(50);
    }
    return async reason => {
      if (reason === 'offline') await writeFile(path.join(stage, 'drop'), '');
      await writeFile(path.join(stage, 'resume'), '');
      const result = await pending;
      assert.notEqual(result.code, 0);
      assert.equal(result.out, '');
      if (reason === 'offline') {
        assert.match(result.err, /LAN link failed to start/);
        assert.doesNotMatch(result.err, /revoked|sharing-disabled|admission-denied/);
      } else {
        assert.ok(result.err.includes(reason), result.err);
      }
      assert.equal(await readFile(knownFile, 'utf8'), saved);
    };
  }
  const lostBusiness = await holdBusinessDial();
  await lostBusiness('offline');
  const resetHandoff = await holdBusinessDial();
  const pendingClose = once(second.stream, 'close');
  const handshake = createConnection({ host: '127.0.0.1', port: Number(address.split(':').at(-1)) });
  await once(handshake, 'connect');
  handshake.write(Buffer.from([22, 3]));
  const interrupted = new Promise(resolve => {
    handshake.on('error', () => {});
    handshake.once('close', resolve);
    handshake.resume();
  });
  const beforeReset = await readFile(knownFile, 'utf8');
  await share('reset');
  await resetHandoff('revoked');
  await Promise.all([pendingClose, interrupted]);
  hold.stdin.end();
  const stale = await run([...clientArgs, '--', 'mcp', 'list']);
  assert.notEqual(stale.code, 0);
  assert.match(stale.err, /--pair.*Pairing was reset.*revoked/);
  assert.equal(stale.out, '');
  assert.equal(await readFile(knownFile, 'utf8'), beforeReset);
  assert.doesNotMatch(stale.err, /Pairing code: /, 'reconnect must try its saved credential');
  const current = await share('status');
  assert.ok(!('token' in current) && !('code' in current));
  const repaired = await run([...clientArgs, '--pair', '--', 'mcp', 'list'], (await issue()) + '\n');
  assert.equal(repaired.code, 0, repaired.err);
  const reconnected = await run([...clientArgs, '--', 'mcp', 'list']);
  assert.equal(reconnected.code, 0, reconnected.err);
  assert.doesNotMatch(reconnected.err, /Pairing code: /);
  const selected = await run(['--home', path.join(a, 'rust'), 'known'], '', helper);
  assert.equal(JSON.parse(selected.out).find(device => device.verified).identity, pin);
  const beforeSelection = await readFile(knownFile, 'utf8');
  const otherPin = (pin[0] === 'a' ? 'b' : 'a') + pin.slice(1);
  const changed = await run(['--home', path.join(a, 'rust'), 'tunnel', address],
    JSON.stringify({ identity: otherPin, code: await issue(), remember: true }) + '\n', helper);
  assert.notEqual(changed.code, 0);
  assert.match(changed.err, /selected computer identity changed/);
  assert.equal(await readFile(knownFile, 'utf8'), beforeSelection);
  let staleDials = 0;
  const staleRoutes = [];
  for (let i = 0; i < 3; i++) {
    const withdrawn = createServer(socket => {
      staleDials++;
      socket.on('error', () => {});
      socket.resume();
    });
    withdrawn.listen(0, '127.0.0.1');
    await once(withdrawn, 'listening');
    t.after(() => withdrawn.close());
    staleRoutes.push({ type: 'lan', endpoint: `127.0.0.1:${withdrawn.address().port}` });
  }
  const staleAddress = staleRoutes[0].endpoint;
  const saved = JSON.parse(await readFile(knownFile, 'utf8'));
  saved.devices[pin].routes.unshift(...staleRoutes);
  await writeFile(knownFile, JSON.stringify(saved));
  const fallbackStarted = Date.now();
  const fallback = await run(['--home', a, 'share', 'connect', staleAddress, '--', 'mcp', 'list']);
  assert.equal(fallback.code, 0, fallback.err);
  assert.ok(Date.now() - fallbackStarted < 30_000, 'the next route connects within the picker deadline');
  assert.equal(staleDials, staleRoutes.length);
  const afterFallback = JSON.parse(await readFile(knownFile, 'utf8'));
  assert.equal(afterFallback.devices[pin].preferred, 'lan');
  assert.deepEqual(afterFallback.devices[pin].routes, [
    { type: 'lan', endpoint: address }, ...staleRoutes,
  ]);
  const named = await run(['--home', a, '--target', current.name, '--cwd', folder, 'mcp', 'list']);
  assert.equal(named.code, 0, named.err);
  assert.equal(named.out, reconnected.out);
  assert.equal(staleDials, staleRoutes.length, 'a named reconnect starts with the last successful route');
  const alternateAddress = address.replace('127.0.0.1', 'localhost');
  const alternate = await run(['--home', a, 'share', 'connect', alternateAddress, '--', 'mcp', 'list']);
  assert.equal(alternate.code, 0, alternate.err);
  assert.doesNotMatch(alternate.err, /Pairing code: /, 'a different route to the same authenticated instance can reconnect');
  const remembered = JSON.parse(await readFile(knownFile, 'utf8'));
  assert.deepEqual(remembered.devices[pin].routes[0], { type: 'lan', endpoint: alternateAddress });
  const disabledHandoff = await holdBusinessDial();
  const stopped = await share('disable');
  await disabledHandoff('sharing-disabled');
  assert.deepEqual(stopped.addresses, []);
  assert.deepEqual(stopped.types, []);
  const withdrawnPort = createConnection({host: '127.0.0.1', port: Number(address.split(':').at(-1))});
  await assert.rejects(once(withdrawnPort, 'connect'), { code: 'ECONNREFUSED' });
  const reopened = await share('enable');
  const previousCertificate = remembered.devices[pin].certificate;
  const restart = await run(['--home', a, 'share', 'connect', reopened.addresses[0], '--', 'mcp', 'list']);
  assert.equal(restart.code, 0, restart.err);
  assert.deepEqual(JSON.parse(await readFile(knownFile, 'utf8')).devices[pin].certificate, previousCertificate);
  const lastCode = await issue();
  const lastPair = await run(['--home', guest, 'share', 'connect', reopened.addresses[0], '--no-remember', '--', 'mcp', 'list'], lastCode + '\n');
  assert.equal(lastPair.code, 0, lastPair.err);
  process.kill(supervisor, 'SIGKILL');
  await waitForDiagnostic('starting repaired helper');
  assert.ok(!('pairing' in JSON.parse(await readFile(settingsFile, 'utf8'))));
  const recovered = await share('rename', name);
  const spent = await run(['--home', guest, 'share', 'connect', recovered.addresses[0], '--', 'mcp', 'list'], lastCode + '\n');
  assert.notEqual(spent.code, 0);
  assert.match(spent.err, /invalid or expired/i);
  await share('disable');
});

test('an additional sharing row can enroll, reconnect and unload independently', { timeout: 180_000 }, async t => {
  const { temp, a, b, start, run } = await environment(t);
  const binary = path.join(temp, 'dim-sharing' + suffix);
  const transport = 'dim-terminal-transport' + suffix;
  await copyFile(path.join(path.dirname(helper), transport), path.join(temp, transport));
  const build = spawn('go', ['build', '-mod=readonly', '-trimpath', '-ldflags=-s -w',
    '-tags', 'sharingmethodfixture', '-o', binary, '.'], {
    cwd: path.resolve(import.meta.dirname, '../runtime/native-sharing'), env: { ...process.env, CGO_ENABLED: '0' },
    stdio: 'inherit', signal: t.signal,
  });
  assert.equal((await once(build, 'close'))[0], 0);
  const endpoint = windows ? String.raw`\\.\pipe\dim-test-${randomUUID()}` : path.join(b, 'daemon.sock');
  const app = start(['app-server', '--home', b, '--model-config', model, '--sharing-helper', binary,
    windows ? '--pipe' : '--unix', endpoint, '--no-ws']);
  const appClosed = once(app, 'close');
  app.stderr.resume();
  await once(app.stdout, 'data');
  async function share(...args) {
    const reply = await run(['--home', b, ...args], '', binary);
    assert.equal(reply.code, 0, reply.err);
    return JSON.parse(reply.out);
  }
  const tunnels = [];
  async function tunnel(method, address, code = '') {
    const child = start(['--home', a, 'tunnel', method + '://' + address], binary);
    const closed = once(child, 'close');
    tunnels.push({ child, closed });
    child.stdin.write(JSON.stringify({ code, remember: true }) + '\n');
    const ready = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
    const { value, done } = await ready.next();
    assert.equal(done, false, 'tunnel closed before authentication');
    const target = JSON.parse(value);
    assert.equal(target.link, method);
    const client = await rpc(target.endpoint);
    t.after(() => client.stream.destroy());
    return { client, closed };
  }
  try {
    const initial = await share('method', 'lan', 'on');
    assert.deepEqual(initial.types.map(row => row.id), ['lan']);
    const settingsFile = path.join(b, 'sharing', 'sharing.json');
    assert.equal(JSON.parse(await readFile(settingsFile, 'utf8')).version, 3);
    const lan = await tunnel('lan', initial.addresses[0], (await share('pair-code')).code);
    const { result: { sessionId } } = await lan.client.call('session.create', { cwd: temp });
    const enabled = await share('method', 'test-tcp', 'on');
    assert.deepEqual(enabled.types.map(row => row.id), ['lan', 'test-tcp']);
    assert.deepEqual(enabled.addresses, initial.addresses);
    assert.deepEqual(enabled.types[1].config, { profile: 'test-tcp' });
    const extra = await tunnel('test-tcp', enabled.types[1].routes[0], (await share('pair-code')).code);
    assert.equal((await extra.client.call('session.attach', { sessionId })).result.sessionId, sessionId);
    const picker = await run(['--home', a, 'known', '--picker'], '', binary);
    assert.equal(picker.code, 0, picker.err);
    assert.ok(JSON.parse(picker.out).methods.includes('test-tcp'));
    const savedSettings = JSON.parse(await readFile(settingsFile, 'utf8'));
    assert.equal(savedSettings.version, 4);
    assert.deepEqual(savedSettings.methods, ['lan', 'test-tcp']);
    const one = await share('method', 'test-tcp', 'off');
    assert.deepEqual(one.types.map(row => row.id), ['lan']);
    await extra.closed;
    assert.equal((await lan.client.call('session.attach', { sessionId })).result.sessionId, sessionId);
    const again = await share('method', 'test-tcp', 'on');
    const reconnected = await tunnel('test-tcp', again.types[1].routes[0]);
    const onlyExtra = await share('method', 'lan', 'off');
    assert.deepEqual(onlyExtra.types.map(row => row.id), ['test-tcp']);
    await lan.closed;
    assert.equal((await reconnected.client.call('session.attach', { sessionId })).result.sessionId, sessionId);
  } finally {
    for (const { child } of tunnels) child.stdin.end();
    await Promise.all(tunnels.map(tunnel => tunnel.closed));
    const stopped = await run(['--home', b, 'daemon', 'stop'], '', cli, { DIMCODE_TERMINAL_PROXY: endpoint });
    assert.equal(stopped.code, 0, stopped.err);
    assert.match(stopped.out, /Daemon stopped/);
    assert.equal((await appClosed)[0], 0);
  }
});

test('a saved address can be paired with a replacement after forgetting the old computer', {timeout: 90_000}, async t => {
  const {temp, a, start, run} = await environment(t);
  async function command(args, input = '', program = cli) {
    const result = await run(args, input, program);
    assert.equal(result.code, 0, result.err);
    return result.out;
  }
  async function host(label) {
    const home = path.join(temp, label, 'rust');
    await mkdir(home, {recursive: true, mode: 0o700});
    const endpoint = windows ? String.raw`\\.\pipe\dim-test-${randomUUID()}` : path.join(home, 'daemon.sock');
    const server = start(['app-server', '--home', home, '--model-config', model, '--sharing-helper', helper,
      windows ? '--pipe' : '--unix', endpoint, '--no-ws']);
    server.stderr.resume();
    await once(server.stdout, 'data');
    const share = async (...args) => JSON.parse(await command(['--home', home, ...args], '', helper));
    await share('rename', 'Office');
    const {addresses: [address]} = await share('enable');
    return {address, code: async () => (await share('pair-code')).code};
  }
  const old = await host('old'), other = await host('other'), replacement = await host('replacement');
  let destination = old.address;
  const proxy = createServer(incoming => {
    const outgoing = createConnection({host: '127.0.0.1', port: Number(destination.split(':').at(-1))});
    incoming.on('error', () => outgoing.destroy());
    outgoing.on('error', () => incoming.destroy());
    incoming.pipe(outgoing).pipe(incoming);
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  t.after(() => proxy.close());
  const address = '127.0.0.1:' + proxy.address().port;
  const args = (target, ...flags) => ['--home', a, 'share', 'connect', target, ...flags, '--', 'mcp', 'list'];
  const devices = async () => JSON.parse(await readFile(path.join(a, 'rust', 'sharing', 'devices.json'))).devices;
  assert.notEqual(other.address, '127.0.0.1:7443');
  const initialCode = await other.code();
  assert.equal(initialCode.split('-').length, 4);
  const wrongCode = (initialCode[0] === '0' ? '1' : '0') + initialCode.slice(1);
  const refused = await run(args('127.0.0.1'), wrongCode + '\n');
  assert.notEqual(refused.code, 0);
  assert.match(refused.err, /invalid or expired/);
  await assert.rejects(devices(), {code: 'ENOENT'});
  await command(args('127.0.0.1'), initialCode.toLowerCase().replaceAll('-', '') + '\n');
  const [first] = Object.values(await devices());
  assert.deepEqual(first.routes, [{type: 'lan', endpoint: other.address}]);
  await command(args('127.0.0.1'));
  const unrelated = await devices();
  await command(args(address, '--pair'), (await old.code()) + '\n');
  const before = await devices();
  assert.equal(Object.keys(before).length, 2);
  destination = replacement.address;
  const code = (await replacement.code()) + '\n';
  const rePair = await run(args(address, '--pair'), code);
  assert.notEqual(rePair.code, 0);
  assert.match(rePair.err, /pin-mismatch/);
  assert.match(rePair.err, /share forget/);
  const ambiguous = await run(['--home', a, 'share', 'forget', 'Office']);
  assert.notEqual(ambiguous.code, 0);
  assert.match(ambiguous.err, /multiple computers match/);
  assert.match(ambiguous.err, /Office-1/);
  assert.match(ambiguous.err, /Office-2/);
  assert.doesNotMatch(ambiguous.err, /127\.0\.0\.1:\d/);
  const ambiguousIP = await run(['--home', a, 'share', 'forget', '127.0.0.1']);
  assert.notEqual(ambiguousIP.code, 0);
  assert.deepEqual(await devices(), before);
  await command(['--home', a, 'share', 'forget', address]);
  assert.deepEqual(await devices(), unrelated);
  await command(args(address), code);
  const after = await devices();
  const newPin = Object.keys(after).find(pin => !(pin in before));
  assert.ok(newPin);
  assert.deepEqual(after[newPin].routes, [{type: 'lan', endpoint: address}]);
  assert.deepEqual(Object.keys(after).sort(), [...Object.keys(unrelated), newPin].sort());
  await command(args(other.address));
});

test('Windows status preserves the owner and permissions of an existing sharing directory', {skip: !windows}, async t => {
  const {a, run} = await environment(t);
  const status = () => run(['--home', a, 'status'], '', helper);
  const dir = path.join(a, 'sharing');
  const acl = async script => {
    const result = await run(['-NoProfile', '-NonInteractive', '-Command', "$ErrorActionPreference = 'Stop'; " + script],
      '', 'powershell.exe', { DIM_TEST_SHARING_DIR: dir });
    assert.equal(result.code, 0, result.err);
    return result.out.trim();
  };
  assert.equal((await status()).code, 0);
  const descriptor = () => acl('(Get-Acl -LiteralPath $env:DIM_TEST_SHARING_DIR).Sddl');
  const original = await descriptor();
  const existing = await status();
  assert.equal(existing.code, 0, existing.err);
  assert.equal(await descriptor(), original);
  const change = await run([dir, '/grant', '*S-1-1-0:(OI)(CI)R'], '', 'icacls.exe');
  assert.equal(change.code, 0, change.err);
  const elevated = await acl('([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)');
  if (elevated === 'True') {
    const otherOwner = await run([dir, '/setowner', '*S-1-5-32-544'], '', 'icacls.exe');
    assert.equal(otherOwner.code, 0, otherOwner.err);
  }
  const before = await descriptor();
  const refusal = await status();
  assert.notEqual(refusal.code, 0);
  assert.match(refusal.err, elevated === 'True' ? /different owner/ : /private inheritable access list/);
  assert.equal(await descriptor(), before);
});

test('a native file receipt arrives before the client closes the socket or named pipe', { timeout: 30_000 }, async (t) => {
  const { temp, b, start } = await environment(t);
  const native = path.join(b, 'rust');
  const endpoint = windows ? String.raw`\\.\pipe\dim-test-${randomUUID()}` : path.join(native, 'daemon.sock');
  await mkdir(native, { recursive: true, mode: 0o700 });
  const server = start(['app-server', '--home', native, '--model-config', model,
    windows ? '--pipe' : '--unix', endpoint, '--no-ws']);
  await once(server.stdout, 'data');
  const control = await rpc(endpoint);
  const binary = await rpc(endpoint);
  try {
    const { result: session } = await control.call('session.create', { cwd: temp });
    const bytes = Buffer.from([0, 10, 255, 0, 128]);
    const method = 'native.uploadSessionFile';
    const params = { sessionId: session.sessionId, name: '记录 1.bin', byteLength: bytes.length, image: false };
    binary.stream.write(JSON.stringify({ jsonrpc: '2.0', id: 2, method, params }) + '\n');
    await binary.receive(message => message.method === method + '.ready');
    binary.stream.write(bytes);
    const receipt = await binary.receive(message => message.id === 2);
    assert.ok(receipt.result, JSON.stringify(receipt.error));
    assert.deepEqual(await readFile(receipt.result.path), bytes);
  } finally {
    binary.stream.destroy();
    control.stream.destroy();
  }
});

test('daemon stop reports the same cleanup result through direct and shared connections', { timeout: 90_000 }, async (t) => {
  const { temp, a, start, run } = await environment(t);
  for (const fail of [false, true]) {
    await t.test(fail ? 'remote stop preserves a delayed cleanup error' : 'remote stop waits for successful cleanup', async () => {
      const results = [];
      for (const shared of [false, true]) {
        const home = path.join(temp, 'stop-' + Number(fail) + Number(shared));
        const native = path.join(home, 'rust');
        const endpoint = windows ? String.raw`\\.\pipe\dim-test-${randomUUID()}` : path.join(native, 'daemon.sock');
        await mkdir(native, { recursive: true, mode: 0o700 });
        const owner = start(['--home', native, '--model-config', model, windows ? '--pipe' : '--unix', endpoint,
          '--no-ws', '--sharing-helper', helper], fixture, fail ? { DIM_TEST_FAIL_CLEANUP: '1' } : {});
        const ended = once(owner, 'close');
        let diagnostics = '';
        owner.stderr.on('data', chunk => { diagnostics += chunk; });
        const ready = createInterface({ input: owner.stdout })[Symbol.asyncIterator]();
        assert.equal((await ready.next()).done, false, diagnostics);
        const setup = await rpc(endpoint);
        assert.ok((await setup.call('session.create', { cwd: temp })).result);
        setup.stream.destroy();
        let args = ['--home', home], input = '';
        if (shared) {
          const enabled = await run(['--home', native, 'enable'], '', helper);
          assert.equal(enabled.code, 0, enabled.err);
          const { addresses } = JSON.parse(enabled.out);
          const issued = await run(['--home', native, 'pair-code'], '', helper);
          assert.equal(issued.code, 0, issued.err);
          args = ['--home', a, 'share', 'connect', addresses[0], '--pair', '--'];
          input = JSON.parse(issued.out).code + '\n';
        }
        const directPipe = !shared && windows ? { DIMCODE_TERMINAL_PROXY: endpoint } : {};
        const result = await run([...args, 'daemon', 'stop'], input, cli, directPipe);
        assert.equal(result.code === 0, !fail, result.err);
        if (fail) assert.match(result.err, /shutdown_failed/);
        else assert.match(result.out, /Daemon stopped/);
        results.push(result);
        const [code] = await ended;
        assert.equal(code === 0, !fail);
      }
      const [direct, shared] = results;
      assert.equal(shared.code, direct.code);
      assert.equal(shared.out, direct.out);
      assert.equal(shared.err.replace('Pairing code: ', ''), direct.err);
    });
  }
});

test('paired LAN and tailnet routes reconnect to the same native server', {
  skip: !process.env.DIM_TEST_TAILNET, timeout: 180_000,
}, async t => {
  const {temp, a, b, env, start, run} = await environment(t);
  const busy = createServer();
  busy.listen(0, '127.0.0.1');
  await once(busy, 'listening');
  t.after(() => busy.close());
  env.DIMCODE_SHARING_LISTEN = '127.0.0.1:' + busy.address().port;
  async function share(home, ...args) {
    const result = await run(['--home', home, 'share', ...args]);
    assert.equal(result.code, 0, result.err);
    return JSON.parse(result.out);
  }
  await share(a, 'tailscale', 'backend', 'alpha');
  await share(b, 'tailscale', 'backend', 'bravo');
  await share(b, 'tailscale', 'allow', 'alpha-dial-1');
  const target = path.join(b, 'rust', 'daemon.sock');
  const supervisorHelper = path.join(temp, 'supervisor-helper');
  await writeFile(supervisorHelper, '#!/bin/sh\necho $$ > "$2/sharing-supervisor.pid"\nexec "$DIM_TEST_SHARING_HELPER" "$@"\n', {mode: 0o700});
  env.DIM_TEST_SHARING_HELPER = helper;
  const server = start(['app-server', '--sharing-helper', supervisorHelper, '--home', path.dirname(target), '--model-config', model, '--no-ws', '--unix', target]);
  server.stderr.resume();
  await once(server.stdout, 'data');
  const {name, types} = await share(b, 'enable');
  assert.equal(types.find(row => row.id === 'lan').state, 'unavailable');
  const status = types.find(row => row.id === 'tailscale');
  const {code} = await share(b, 'pair-code');
  assert.equal(status.state, 'ready', status.error);
  await new Promise(resolve => busy.close(resolve));
  const {addresses: [address]} = await share(b, 'rename', name);
  assert.ok(address);
  const ipv6 = await run(['--home', a, 'share', 'connect', 'tailscale://[fd7a:115c:a1e0::1]:7445', '--', 'mcp', 'list']);
  assert.notEqual(ipv6.code, 0);
  assert.match(ipv6.err, /enter its MagicDNS name/);
  assert.doesNotMatch(ipv6.err, /Pairing code:/);
  const candidates = await share(a, 'discover');
  const candidate = candidates.find(d => d.name === 'bravo' && !d.verified);
  assert.equal(candidate?.routes[0].type, 'tailscale');
  const entry = candidate.routes[0].endpoint;
  const remote = 'tailscale://' + entry;
  const connect = (addr, ...input) => run(['--home', a, 'share', 'connect', addr, '--', 'mcp', 'list'], ...input);
  await rejectDifferentComputer(start, a, remote, code);
  const wrongCode = (code[0] === 'A' ? 'B' : 'A') + code.slice(1);
  const denied = await connect(remote, wrongCode + '\n');
  assert.notEqual(denied.code, 0);
  assert.match(denied.err, /invalid or expired/i);
  await assert.rejects(readFile(path.join(a, 'rust', 'sharing', 'devices.json')), {code: 'ENOENT'});
  const paired = await connect(remote, code + '\n');
  assert.equal(paired.code, 0, paired.err);
  const [pin] = Object.keys(JSON.parse(await readFile(path.join(a, 'rust', 'sharing', 'devices.json'))).devices);
  const proxy = createServer(incoming => {
    const outgoing = createConnection({port: Number(address.split(':').at(-1)), host: '127.0.0.1'});
    incoming.on('error', () => outgoing.destroy());
    outgoing.on('error', () => incoming.destroy());
    incoming.pipe(outgoing).pipe(incoming);
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  t.after(() => proxy.close());
  const lan = '127.0.0.1:' + proxy.address().port;
  async function tunnel(addr, kind, use) {
    const child = start(['--home', path.join(a, 'rust'), 'tunnel', addr], helper);
    const exited = once(child, 'close');
    let diagnostics = '';
    child.stderr.on('data', chunk => { diagnostics += chunk; });
    child.stdin.write(JSON.stringify({identity: pin, remember: true}) + '\n');
    const {value, done} = await createInterface({input: child.stdout})[Symbol.asyncIterator]().next();
    assert.equal(done, false, diagnostics);
    const ready = JSON.parse(value);
    assert.equal(ready.identity, pin);
    assert.equal(ready.link, kind);
    if (addr.startsWith('tailscale://')) assert.equal(ready.address, addr);
    const client = await rpc(ready.endpoint);
    try {
      return await use(client);
    } finally {
      client.stream.destroy();
      child.stdin.end();
      await exited;
    }
  }
  const sessionId = await tunnel(lan, 'lan', async client =>
    (await client.call('session.create', {cwd: temp})).result.sessionId);
  const list = await run(['--home', path.join(a, 'rust'), 'known'], '', helper);
  assert.deepEqual(JSON.parse(list.out), [{name, label: name, identity: pin, verified: true, routes: [
    {type: 'lan', endpoint: lan}, {type: 'tailscale', endpoint: entry},
  ]}]);
  await tunnel(remote, 'tailscale', client => client.call('session.attach', {sessionId}));
  await share(b, 'tailscale', 'allow', 'unlisted-client');
  await tunnel(name, 'lan', async client =>
    assert.equal((await client.call('session.attach', {sessionId})).result.sessionId, sessionId));
  await share(b, 'tailscale', 'allow', 'tag:dim-client');
  await new Promise(resolve => proxy.close(resolve));
  for (let i = 0; i < 2; i++) {
    await tunnel(name, 'tailscale', async client => {
      assert.equal((await client.call('session.attach', {sessionId})).result.sessionId, sessionId);
      const session = (await client.call('session.active', {})).result.find(s => s.sessionId === sessionId);
      assert.equal(await realpath(session.cwd), await realpath(temp));
    });
    const record = JSON.parse(await readFile(path.join(a,'rust','sharing','devices.json'))).devices[pin];
    assert.equal(record.preferred,'tailscale');
    assert.ok(record.certificate);
  }
  const supervisor = Number(await readFile(path.join(b, 'rust', 'sharing-supervisor.pid'), 'utf8'));
  const settings = path.join(b, 'rust', 'sharing', 'sharing.json');
  const before = await readFile(settings, 'utf8');
  process.kill(supervisor, 'SIGSTOP');
  const reset = share(b, 'reset');
  try {
    for (let i = 0; i < 100 && await readFile(settings, 'utf8') === before; i++) await delay(30);
    assert.notEqual(await readFile(settings, 'utf8'), before);
    const stale = await connect(remote);
    assert.notEqual(stale.code, 0);
    assert.match(stale.err, /revoked/);
  } finally {
    process.kill(supervisor, 'SIGCONT');
    await reset;
  }
  const fresh = await share(b, 'pair-code');
  const repaired = await run(['--home', a, 'share', 'connect', lan, '--pair', '--', 'mcp', 'list'], fresh.code + '\n');
  assert.equal(repaired.code, 0, repaired.err);
  const store = JSON.parse(await readFile(path.join(a, 'rust', 'sharing', 'devices.json')));
  assert.deepEqual(Object.keys(store.devices), [pin]);
  assert.equal(store.devices[pin].preferred, 'tailscale');
  await tunnel(name, 'tailscale', async client => {
    const off = await share(b, 'method', 'lan', 'off');
    assert.deepEqual(off.types.map(row => row.id), ['tailscale']);
    assert.equal((await client.call('session.attach', {sessionId})).result.sessionId, sessionId);
    await share(b, 'method', 'lan', 'on');
  });
  await tunnel(address, 'lan', async client => {
    const off = await share(b, 'method', 'tailscale', 'off');
    assert.deepEqual(off.types.map(row => row.id), ['lan']);
    assert.equal((await client.call('session.attach', {sessionId})).result.sessionId, sessionId);
    await share(b, 'method', 'tailscale', 'on');
  });

  await t.test('same-node handoff and live listener readiness', {
    skip: !process.env.DIM_TEST_TAILNET_CONTROL,
  }, async () => {
    const guest = path.join(temp, 'guest');
    await share(guest, 'tailscale', 'backend', 'guest');
    const via = process.env.DIM_TEST_TAILNET_HANDOFF;
    async function changeTailnet(action) {
      const response = await fetch(process.env.DIM_TEST_TAILNET_CONTROL + '/' + action, {method: 'POST'});
      assert.equal(response.status, 204);
    }
    const claim = () => run(['--home', guest, 'share', 'connect', via, '--', 'mcp', 'list'], wrongCode + '\n');
    const forgotten = await run(['--home', a, 'share', 'forget', name]);
    assert.equal(forgotten.code, 0, forgotten.err);
    await share(b, 'tailscale', 'allow', 'handoff');
    const viaCode = await share(b, 'pair-code');
    const viaPair = await connect(via, viaCode.code + '\n');
    assert.equal(viaPair.code, 0, viaPair.err);
    for (const allow of ['handoff', 'tag:dim-handoff']) {
      await share(b, 'tailscale', 'allow', allow);
      await tunnel(via, 'tailscale', async first => {
        await changeTailnet('cancel-candidate');
        const cancelled = await claim();
        assert.notEqual(cancelled.code, 0);
        assert.doesNotMatch(cancelled.err, /invalid or expired/i);
        assert.equal((await first.call('session.attach', {sessionId})).result.sessionId, sessionId);
        const refused = await claim();
        assert.notEqual(refused.code, 0);
        assert.match(refused.err, /invalid or expired/i);
        assert.equal((await first.call('session.attach', {sessionId})).result.sessionId, sessionId);
        await tunnel(via, 'tailscale', async second =>
          assert.equal((await second.call('session.attach', {sessionId})).result.sessionId, sessionId));
        assert.equal((await first.call('session.attach', {sessionId})).result.sessionId, sessionId);
      });
    }
    for (const [op, state] of [['expire', 'unavailable'], ['renew', 'ready']]) {
      await changeTailnet(op);
      const deadline = Date.now() + 35_000;
      for (;;) {
        const link = (await share(b, 'status')).types.find(row => row.id === 'tailscale');
        if (link?.state === state) {
          if (op === 'expire') {
            assert.equal(link.error, 'node-key-expired');
            assert.deepEqual(link.routes, []);
          } else {
            assert.ok(link.routes.length);
          }
          break;
        }
        assert.ok(Date.now() < deadline, JSON.stringify(link));
        await delay(200);
      }
    }
  });
});

test('the negotiated RCP limit carries a larger native request and reply over a relay', {
  skip: windows || !process.env.DIM_TEST_RCP_RELAY, timeout: 30_000,
}, async t => {
  const { temp, b, start } = await environment(t);
  const target = path.join(temp, 'server.sock'), proxy = path.join(temp, 'proxy.sock');
  const ready = path.join(temp, 'ready');
  await mkdir(b, { mode: 0o700 });
  const server = start(['app-server', '--home', b, '--no-ws', '--unix', target, '--model-config', model]);
  await once(server.stdout, 'data');
  const roles = ['daemon', 'client'];
  const keys = roles.map(() => generateKeyPairSync('x25519').privateKey.export({format: 'jwk'}));
  const binding = randomBytes(32).toString('base64');
  const kernel = path.join(path.dirname(helper), 'dim-terminal-transport');
  const mounted = [];
  try {
    for (const [i, role] of roles.entries()) {
      const credentialFile = path.join(temp, role + '-grant.json');
      const address = new URL(process.env.DIM_TEST_RCP_RELAY);
      address.searchParams.set('role', role);
      await writeFile(credentialFile, JSON.stringify({
        role, address, binding, expiresAt: new Date(Date.now() + 60_000),
        privateKey: Buffer.from(keys[i].d, 'base64url').toString('base64'),
        peerKey: Buffer.from(keys[1 - i].x, 'base64url').toString('base64'),
      }), {mode: 0o600});
      const isolate = {'rutis/sessions': 'device', accountLink: 'device'};
      const manifest = path.join(temp, role + '.json');
      await writeFile(manifest, JSON.stringify({id: role, runtimes: {go: {binaries: [helper]}}, rows: [
        {id: 'terminal', name: 'go:dim-rcp-sessions', isolate,
          config: i === 0 ? {role, endpoint: target, accountDir: b, workingDirectory: temp} : {role, endpoint: proxy, accountDir: temp, ready}},
        {id: 'link', name: 'go:link-rcp', isolate,
          config: {linkId: 'device', credentialFile, lifecycleService: 'accountLink', maxMessage: i === 0 ? 4096 : 8192}},
        {id: 'monitor', name: 'go:dim-rcp-monitor', isolate, config: {host: i === 0}},
      ]}));
      const child = start(['rcp', manifest], kernel);
      const closed = once(child, 'close');
      mounted.push({child, closed});
      const lines = createInterface({input: child.stdout});
      const status = await Promise.race([once(lines, 'line').then(([line]) => JSON.parse(line)), closed.then(() => null)]);
      assert.equal(status?.phase, 'mounted');
    }
    for (let i = 0; i < 150; i++) {
      if ((await readdir(temp)).includes('ready')) break;
      await delay(50);
    }
    const direct = await rpc(target), remote = await rpc(proxy);
    try {
      assert.equal(remote.hello.instanceId, direct.hello.instanceId);
      const id = 'large-' + 'x'.repeat(96 * 1024);
      remote.stream.write(JSON.stringify({jsonrpc: '2.0', id, method: 'session.active', params: {}}) + '\n');
      const reply = await remote.receive(message => message.id === id);
      const expected = await direct.call('session.active', {});
      assert.deepEqual(expected.result, []);
      assert.deepEqual(reply.result, expected.result);
      assert.deepEqual((await remote.call('session.active', {})).result, reply.result);
    } finally {
      direct.stream.destroy();
      remote.stream.destroy();
    }
  } finally {
    for (const {child} of mounted) child.stdin.end();
    await Promise.all(mounted.map(({closed}) => closed));
  }
  const file = path.join(temp, 'client-grant.json');
  const grant = JSON.parse(await readFile(file, 'utf8'));
  for (const [reason, expected] of [
    ['version', 'incompatible RCP version'], ['credential', 'device authorization refused'],
  ]) {
    const address = new URL(grant.address);
    address.pathname = '/' + reason;
    address.searchParams.set('ticket', randomBytes(24).toString('hex'));
    grant.address = address.toString();
    await writeFile(file, JSON.stringify(grant), {mode: 0o600});
    const child = start(['rcp', path.join(temp, 'client.json')], kernel);
    let diagnostics = '';
    for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => { diagnostics += chunk; });
    const [code] = await once(child, 'close');
    assert.notEqual(code, 0);
    assert.ok(diagnostics.includes(expected), 'missing link refusal diagnostic: ' + reason);
    for (const sensitive of [address.searchParams.get('ticket'), grant.privateKey, grant.binding]) {
      assert.ok(!diagnostics.includes(sensitive), 'refusal included connection credentials');
    }
  }
});

async function requestMobileTicket(installation, policy) {
  const { privateKey, publicKey } = generateKeyPairSync('x25519');
  const clientPublicKey = publicKey.export({ format: 'der', type: 'spki' }).subarray(-32).toString('base64');
  const response = await fetch(process.env.DIM_TEST_RCP_MANAGER + '/v1/remote/connections?awaitHostReady=true', {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(7000),
    body: JSON.stringify({ computerId: 'host', clientDeviceId: installation, clientPublicKey, requestedClientPolicy: policy }),
  });
  const ticket = response.ok ? (await response.json()).ticket : null;
  if (ticket) assert.equal(ticket.clientPublicKey, clientPublicKey);
  return { status: response.status, ticket, privateKey, clientPublicKey };
}

async function mobilePeer({ ticket, privateKey, clientPublicKey }, capabilities = ['host_message_chunks_v1']) {
  const hostKey = createPublicKey({ format: 'der', type: 'spki', key: Buffer.concat([
    Buffer.from('302a300506032b656e032100', 'hex'), Buffer.from(ticket.hostPublicKey, 'base64'),
  ]) });
  const secret = diffieHellman({ privateKey, publicKey: hostKey });
  const key = Buffer.from(hkdfSync('sha256', secret, Buffer.from(ticket.id), 'dim-rcp-v1', 32));
  const url = new URL(ticket.relayUrl + '/connect/' + encodeURIComponent(ticket.id));
  url.search = new URLSearchParams({ role: 'client', ticket: ticket.id }).toString();
  const ws = new WebSocket(url);
  ws.binaryType = 'arraybuffer';
  const closed = once(ws, 'close');
  const response = async id => {
    for await (const [event] of on(ws, 'message', { signal: AbortSignal.timeout(5000), close: ['close'] })) {
      const frame = Buffer.from(event.data);
      assert.equal(frame.readUInt32BE(), 12);
      const decrypt = createDecipheriv('aes-256-gcm', key, frame.subarray(4, 16));
      decrypt.setAuthTag(frame.subarray(-16));
      const message = JSON.parse(Buffer.concat([decrypt.update(frame.subarray(16, -16)), decrypt.final()]));
      if (message.id === id) return message;
      assert.equal(message.id, undefined);
    }
    assert.fail('mobile connection closed before the reply');
  };
  try {
    await once(ws, 'open', { signal: AbortSignal.timeout(5000) });
    const pair = response(0);
    ws.send(JSON.stringify({ jsonrpc: '2.0', id: 0, method: 'rcp.pair', params: {
      publicKey: clientPublicKey, capabilities,
    } }));
    const expected = capabilities.includes('input_accepted_v1')
      ? { ok: true, capabilities: ['input_accepted_v1'] }
      : { ok: true };
    assert.deepEqual(await pair, { jsonrpc: '2.0', id: 0, result: expected });
  } catch (error) {
    ws.close();
    throw error;
  }
  let id = 0;
  return { ws, closed, ticket, async call(method, params = {}) {
    const reply = response(++id);
    const nonce = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', key, nonce);
    ws.send(Buffer.concat([Buffer.from([0, 0, 0, 12]), nonce, cipher.update(JSON.stringify({
      jsonrpc: '2.0', id, method, params,
    })), cipher.final(), cipher.getAuthTag()]));
    const result = await reply;
    assert.equal(result.id, id);
    return result;
  } };
}

test('account device lifecycle isolates two active computers', {
  skip: !process.env.DIM_TEST_RCP_HOMES, timeout: 120_000,
}, async t => {
  const root = process.env.DIM_TEST_RCP_HOMES;
  const {start, run, temp} = await environment(t);
  let tui;
  if (process.env.DIM_TEST_RCP_TMUX === '1') {
    const {TmuxCase} = await import('./tui-tmux/harness.mjs');
    tui = new TmuxCase({name: 'rcp-native-terminal', binary: cli, root: path.join(temp, 'ui')});
    await tui.setup({respond: () => ({text: 'Account terminal reply.'})});
    t.after(() => tui.close());
  }
  const home = name => path.join(root, name, 'rust');
  const target = path.join(home('host'), 'daemon.sock');
  const server = start(['app-server', '--home', home('host'), '--model-config', tui?.modelFile ?? model, '--no-ws', '--unix', target, '--sharing-helper', helper]);
  await once(server.stdout, 'data');
  const tunnels = [], mobile = [];
  async function tunnel(name) {
    const child = start(['--home', home(name), 'tunnel', 'rcp://host'], helper);
    const closed = once(child, 'close');
    tunnels.push({child, closed});
    child.stdin.write('{"code":"","remember":false}\n');
    const lines = createInterface({input: child.stdout});
    const ready = await Promise.race([once(lines, 'line').then(([s]) => JSON.parse(s)), closed.then(() => null)]);
    if (!ready) return null;
    return { ...await rpc(ready.endpoint), endpoint: ready.endpoint };
  }
  const direct = await rpc(target);
  let first, second;
  try {
    const picker = await run(['--home', home('first'), 'discover', '--picker'], '', helper);
    assert.equal(picker.code, 0, picker.err);
    const found = JSON.parse(picker.out);
    const selected = found.devices.find(d => d.routes.some(route => route.type === 'rcp'));
    assert.equal(selected.label, 'host');
    assert.equal(selected.verified, true);
    assert.ok(!selected.localPairing);
    assert.ok(!found.methods.includes('rcp'));
    const endpoint = selected.routes.find(r => r.type === 'rcp').endpoint;
    const selector = '@' + createHash('sha256').update(endpoint + '\0' + selected.identity).digest('base64url');
    const connect = target => run(['--home', path.dirname(home('first')), 'share', 'account', 'connect', target, '--', 'mcp', 'list']);
    assert.notEqual((await connect(selected.label)).code, 0);
    const command = await connect(selector);
    assert.equal(command.code, 0, command.err);
    const otherAccount = path.join(root, 'other-ticket-account');
    await writeFile(otherAccount, '');
    try {
      assert.notEqual((await connect(selector)).code, 0, 'a ticket for another account must not reach the shared terminal');
    } finally {
      await rm(otherAccount);
    }
    first = await tunnel('first');
    second = await tunnel('second');
    assert.equal(first.hello.instanceId, direct.hello.instanceId);
    assert.deepEqual(second.hello.features, direct.hello.features);
    const created = await first.call('session.create', {cwd: temp});
    const sessionId = created.result.sessionId;
    assert.equal((await first.call('session.attach', {sessionId})).result.sessionId, sessionId);
    const notice = first.receive(m => m.method === 'session.event' && m.params.sessionId === sessionId);
    assert.ok((await second.call('session.submit', {sessionId, text: 'Native account test'})).result);
    await notice;
    const stopped = await second.call('session.stop', {sessionId});
    assert.ifError(stopped.error);
    const catalog = await direct.call('session.catalog', {limit: 20});
    assert.ok(catalog.result.sessions.some(row => row.sessionId === sessionId));
    const failure = 'absent.native.account';
    assert.deepEqual((await first.call(failure, {})).error, (await direct.call(failure, {})).error);
    await verifyUpload(first.endpoint, second, sessionId);
    await verifyUpload(target, direct, sessionId);
    const status = async (...args) => {
      const result = await run(['--home', home('host'), 'account-host', ...args], '', helper);
      assert.equal(result.code, 0, result.err);
      return JSON.parse(result.out);
    };
    const {owner} = await status('status');
    const {devices} = await status('devices', owner);
    assert.equal((await requestMobileTicket('installation-android')).status, 409);
    assert.equal((await status('mobile-enable', owner)).mobileEnabled, true);
    const readyBy = Date.now() + 12000;
    let android;
    do {
      android = await requestMobileTicket('installation-android');
      if (android.status === 200) break;
      assert.equal(android.status, 409);
      assert.ok(Date.now() < readyBy, 'mobile endpoint could not reach the private App Server');
      await delay(100);
    } while (true);
    const androidPeer = await mobilePeer(android);
    mobile.push(androidPeer);
    const iosPeer = await mobilePeer(await requestMobileTicket('installation-ios'));
    mobile.push(iosPeer);
    for (const phone of [androidPeer, iosPeer]) {
      const ping = (await phone.call('rcp.ping')).result;
      assert.equal(ping.ok, true);
      assert.equal(ping.protocolVersion, 2);
      assert.deepEqual(ping.capabilities, [
        'dim.app-server.v4',
        'workspace_catalog_v1',
        'workspace_catalog_page_v1',
        'workspace_terminal_sessions_v1',
        'session_catalog_page_v1',
        'session_load_summary_v1',
      ]);
      const listed = await phone.call('session.list', {limit: 50});
      assert.ifError(listed.error);
      assert.ok(listed.result.sessions.some(row => row.id === sessionId));
      const loaded = await phone.call('session.load', {sessionId, readAccess: true});
      assert.ifError(loaded.error);
      assert.equal(loaded.result.session.id, sessionId);
      assert.equal(loaded.result.access.mode, 'read_only');
      assert.equal(loaded.result.branchId, undefined);
      assert.ok(loaded.result.messages.some(message =>
        message.role === 'user' && message.parts.some(part => part.text === 'Native account test')));
      for (const method of ['submit', 'session.create_and_submit']) {
        assert.equal((await phone.call(method, {sessionId, message: 'Keep this draft'})).error.code, -32602);
      }
      assert.equal((await phone.call('session.send_input')).error.code, -32601);
    }
    for (const [installation, policy] of [['installation-no-platform'], ['installation-unsupported'], ['installation-ios', 'ios_store_v1']]) {
      assert.equal((await requestMobileTicket(installation, policy)).status, 409);
    }
    const oldPending = await mobilePeer(await requestMobileTicket('installation-android'));
    mobile.push(oldPending);
    assert.ok((await androidPeer.call('rcp.ping')).result.ok, 'pending replacement interrupted an active grant');
    const newPending = await mobilePeer(await requestMobileTicket('installation-android'));
    mobile.push(newPending);
    await oldPending.closed;
    assert.ok((await androidPeer.call('rcp.ping')).result.ok, 'retiring a pending attempt interrupted an active grant');
    newPending.ws.close();
    await newPending.closed;
    assert.ok((await androidPeer.call('rcp.ping')).result.ok, 'failed replacement interrupted an active grant');
    const replacement = await mobilePeer(await requestMobileTicket('installation-android'));
    mobile.push(replacement);
    assert.ok((await androidPeer.call('rcp.ping')).result.ok, 'pairing alone interrupted an active grant');
    assert.equal(replacement.ticket.authorizationGeneration, androidPeer.ticket.authorizationGeneration);
    assert.ok((await replacement.call('rcp.ping')).result.ok);
    await androidPeer.closed;
    const prior = replacement.ticket;
    const repair = await fetch(process.env.DIM_TEST_RCP_MANAGER + '/fixture/re-pair/installation-android', { method: 'POST' });
    assert.equal(repair.status, 200);
    const repaired = await repair.json();
    assert.equal(repaired.id, prior.authorizedClientId);
    assert.notEqual(repaired.generation, prior.authorizationGeneration);
    const enhancedMobile = ['host_message_chunks_v1', 'input_accepted_v1'];
    const repairedPeer = await mobilePeer(await requestMobileTicket('installation-android'), enhancedMobile);
    mobile.push(repairedPeer);
    assert.ok((await repairedPeer.call('rcp.ping')).result.ok);
    await replacement.closed;
    const staleNotice = 'rcp-revoked-' + createHash('sha256').update(
      [owner, 'host', prior.authorizedClientId, prior.authorizationGeneration].join('\0'),
    ).digest('hex');
    await writeFile(path.join(home('host'), 'sharing', staleNotice), '', { mode: 0o600 });
    await status('revoke', owner, 'ios', iosPeer.ticket.authorizationGeneration);
    await iosPeer.closed;
    assert.ok((await repairedPeer.call('rcp.ping')).result.ok);
    assert.equal((await requestMobileTicket('installation-ios')).status, 403);
    assert.ok((await repairedPeer.call('rcp.ping')).result.capabilities.includes('input_accepted_v1'));
    const loaded = await repairedPeer.call('session.load', { sessionId, includeTarget: true });
    assert.ifError(loaded.error);
    const { branchId } = loaded.result;
    assert.ok(branchId);
    const clientMessageId = randomUUID();
    const input = { clientMessageId, target: { sessionId, branchId }, message: 'Mobile input after re-pair' };
    const sent = await repairedPeer.call('session.send_input', input);
    assert.ifError(sent.error);
    assert.equal(sent.result.state, 'accepted');
    assert.equal(sent.result.sessionId, sessionId);
    assert.equal(sent.result.branchId, branchId);
    assert.ok(sent.result.inputEventId);
    repairedPeer.ws.close();
    await repairedPeer.closed;
    const reconnected = await mobilePeer(await requestMobileTicket('installation-android'), enhancedMobile);
    mobile.push(reconnected);
    assert.ok((await reconnected.call('rcp.ping')).result.ok);
    assert.deepEqual((await reconnected.call('session.send_status', { clientMessageId })).result, sent.result);
    assert.deepEqual((await reconnected.call('session.send_input', input)).result, sent.result);
    const history = await reconnected.call('session.load', { sessionId });
    assert.ifError(history.error);
    assert.equal(history.result.messages.filter(message => message.role === 'user' &&
      message.parts.some(part => part.text === input.message)).length, 1);
    assert.ok(!(await status('mobile-disable', owner)).mobileEnabled);
    await reconnected.closed;
    assert.equal((await requestMobileTicket('installation-android')).status, 409);
    assert.ok((await first.call('session.active', {})).result);
    const saved = path.join(home('host'), 'sharing', 'rcp-host.json');
    const state = JSON.parse(await readFile(saved));
    state.Token.access_token = 'renewed-test-token';
    await writeFile(saved + '.next', JSON.stringify(state), {mode: 0o600});
    await rename(saved + '.next', saved);
    const offline = path.join(root, 'manager-outage');
    await writeFile(offline, '');
    await delay(4300);
    await rm(offline);
    await delay(4500);
    for (const peer of [first, second]) {
      assert.deepEqual((await peer.call('session.active', {})).result, (await direct.call('session.active', {})).result);
    }
    await writeFile(path.join(root, 'pause-next'), '');
    const pending = tunnel('third');
    const limit = Date.now() + 7000;
    while (!(await readdir(root)).includes('pair-paused')) {
      assert.ok(Date.now() < limit, 'expected an authorized pair to reach the relay');
      await delay(30);
    }
    const third = devices.find(d => d.id === 'third');
    await status('revoke', owner, third.id, third.generation);
    await writeFile(path.join(root, 'resume-pair'), '');
    assert.equal(await pending, null, 'a revoked pending pair must not expose the terminal');
    const device = devices.find(d => d.id === 'first');
    const ended = once(first.stream, 'close');
    const revokedAt = Date.now();
    await status('revoke', owner, device.id, device.generation);
    await ended;
    assert.ok(Date.now() - revokedAt < 8000, 'locally revoked terminal remained connected during a manager outage');
    assert.ok((await second.call('session.active', {})).result);
    await rm(offline);
    assert.equal(await tunnel('first'), null);
    assert.deepEqual((await second.call('session.active', {})).result, (await direct.call('session.active', {})).result);
    if (tui) {
      second.stream.destroy();
      tunnels[1].child.stdin.end();
      await tunnels[1].closed;
      const term = await tui.launch(['--fullscreen'], {
        command: [cli, '--home', path.dirname(home('second')), '--model-config', tui.modelFile],
        waitForComposer: true, cols: 110, rows: 40,
      });
      async function computers() {
        term.key('C-o');
        await term.waitFor(/Commands|Suggestions|Command Palette/);
        term.send('devices');
        term.key('Enter');
        await term.waitFor(/\bhost\s+Dim account remote access[^\n]*\n[^\n]*Add by address/);
      }
      await computers();
      term.key('End', 'Up', 'Enter');
      await term.waitFor('host · Sessions');
      term.key('End', 'Enter');
      await term.waitFor('Enter a path…');
      term.key('End', 'Enter');
      await term.waitFor('Directory path');
      term.send(temp);
      term.key('Enter');
      await term.waitFor('Enter a path…');
      term.key('End', 'Up', 'Enter');
      await term.waitFor('host:');
      await term.sendPrompt('Message from the account terminal');
      await term.waitFor('Account terminal reply.');
      await computers();
      term.key('Home', 'Enter');
      await term.waitForAbsent('host:');
      await term.waitFor('local / fixture-model');
      for (let i = 0; i < 4 && term.capture().includes('closes at /'); i++) {
        term.key('Escape');
        await delay(50);
      }
      await term.waitForAbsent('closes at /');
      await term.untilComposer();
      await computers();
      term.key('End', 'Up', 'Enter');
      await term.waitFor('host · Sessions');
      term.key('Home', 'Enter');
      await term.waitFor('host:');
      await term.waitFor('Message from the account terminal');
      const active = await direct.call('session.active', {});
      const cwd = await realpath(temp);
      assert.ok(active.result.some(s => s.cwd === cwd));
    }
  } finally {
    for (const phone of mobile) phone.ws.close();
    for (const peer of [direct, first, second]) peer?.stream.destroy();
    for (const {child} of tunnels) child.stdin.end();
    await Promise.all(tunnels.map(t => t.closed));
  }
});
