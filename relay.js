/* ============================================================
 * HtmlGamesUnite 公共联机接口  HGURelay v2.0
 * 零依赖 · 不引 CDN · 同源页面均可 <script src="relay.js"></script>
 * 首页 index.html 与各游戏 HTML 共用这一份实现，改中继只改本文件。
 *
 * v2.0 变化（联机服务升级）：
 *   · 双方自主选择服务器：SERVERS 五项，选哪个就只连哪个，不再自动轮换
 *   · 房间码绑定服务器：topic = htmlgamesunite/<srv>/room/<6位码>
 *     不同服务器 / 不同房间码 → 不同 topic，天然互相收不到，等于进不了房间
 *   · 主机在大厅点「创建房间」生成房间码，访客选同服务器 + 输同码加入
 *   · 成员广播 hello / hb / bye，携带 role 与浏览器可见的本地 IP
 *     （WebRTC host candidate，不配置 iceServers → 零新增外部请求）
 *   · 旧邀请链接 ?room=xxxxxx 仍可用（srv 缺省走原自动轮换逻辑，topic 保持旧格式）
 * ============================================================ */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api; // 便于本地测试
  root.HGURelay = api;
})(typeof self !== 'undefined' ? self : (typeof globalThis !== 'undefined' ? globalThis : this), function () {
  'use strict';

  /* ---------- 极简 MQTT 3.1.1 协议层（与旧版逐字节一致） ---------- */
  var MQ = (function () {
    function utf8(s) {
      if (typeof TextEncoder !== 'undefined') return Array.from(new TextEncoder().encode(s));
      var b = unescape(encodeURIComponent(s)), o = [];
      for (var i = 0; i < b.length; i++) o.push(b.charCodeAt(i));
      return o;
    }
    function dec(u) {
      if (typeof TextDecoder !== 'undefined') return new TextDecoder().decode(u);
      var b = ''; for (var i = 0; i < u.length; i++) b += String.fromCharCode(u[i]);
      return decodeURIComponent(escape(b));
    }
    function encLen(n) { var o = []; do { var d = n % 128; n = Math.floor(n / 128); if (n > 0) d |= 0x80; o.push(d); } while (n > 0); return o; }
    function str(s) { var u = utf8(s); return [u.length >> 8, u.length & 255].concat(u); }
    function pack(head, body) { return new Uint8Array([head].concat(encLen(body.length), body)); }
    function connect(cid) { return pack(0x10, [0, 4, 77, 81, 84, 84, 4, 2, 0, 60].concat(str(cid))); }
    function subscribe(topic, id) { return pack(0x82, [id >> 8, id & 255].concat(str(topic), [0])); }
    function publish(topic, data) { return pack(0x30, str(topic).concat(utf8(data))); }
    var ping = function () { return new Uint8Array([0xC0, 0x00]); };
    function readLen(u, at) { var mul = 1, val = 0, i = at, d; do { d = u[i++]; val += (d & 127) * mul; mul *= 128; } while ((d & 128) && i < at + 4); return [val, i]; }
    function parse(buf) {
      var u = new Uint8Array(buf), out = []; var i = 0;
      while (i + 1 < u.length) {
        var type = u[i] >> 4, lr = readLen(u, i + 1), at = lr[1], end = at + lr[0];
        if (end > u.length) break;
        var b = u.slice(at, end);
        if (type === 2) out.push({ type: 'connack', code: b[1] });
        else if (type === 9) out.push({ type: 'suback' });
        else if (type === 13) out.push({ type: 'pingresp' });
        else if (type === 3 && b.length >= 2) {
          var tl = (b[0] << 8) | b[1];
          out.push({ type: 'publish', topic: dec(b.slice(2, 2 + tl)), data: dec(b.slice(2 + tl)) });
        }
        i = end;
      }
      return out;
    }
    return { connect: connect, subscribe: subscribe, publish: publish, ping: ping, parse: parse };
  })();

  /* ---------- 可选服务器：双方必须选同一个才能进同一房间 ---------- */
  var SERVERS = [
    { key: 'cn',   label: '国内 · EMQX',        url: 'wss://broker-cn.emqx.io:8084/mqtt' },
    { key: 'intl', label: '国际 · EMQX',        url: 'wss://broker.emqx.io:8084/mqtt' },
    { key: 'hive', label: 'HiveMQ',             url: 'wss://broker.hivemq.com:8884/mqtt' },
    { key: 'mosq', label: 'Mosquitto 测试',     url: 'wss://test.mosquitto.org:8081/mqtt' },
    { key: 'ecl',  label: 'Eclipse',            url: 'wss://mqtt.eclipseprojects.io:443/mqtt' }
  ];
  var RELAYS = SERVERS.map(function (s) { return s.url; });
  var TOPIC_PREFIX = 'htmlgamesunite/room/';   // 旧格式：srv 缺省时保持兼容

  function serverByKey(k) {
    for (var i = 0; i < SERVERS.length; i++) if (SERVERS[i].key === k) return SERVERS[i];
    return null;
  }
  function serverLabel(k) { var s = serverByKey(k); return s ? s.label : (k || '自动'); }
  function host(u) { try { return new URL(u).host; } catch (e) { return u; } }

  /* ---------- 房间号工具 ---------- */
  function normalizeRoom(r) { return String(r == null ? '' : r).replace(/\D/g, '').slice(0, 6); }
  function randomRoom() {
    var n;
    try { var a = new Uint32Array(1); crypto.getRandomValues(a); n = a[0] % 1000000; }
    catch (e) { n = Math.floor(Math.random() * 1000000); }
    return String(n).padStart(6, '0');
  }
  function roomFromURL(search) {
    try {
      var s = search == null ? (typeof location !== 'undefined' ? location.search : '') : search;
      return normalizeRoom(new URLSearchParams(s).get('room'));
    } catch (e) { return ''; }
  }
  function serverOfURL(search) {
    try {
      var s = search == null ? (typeof location !== 'undefined' ? location.search : '') : search;
      var k = new URLSearchParams(s).get('srv') || '';
      return serverByKey(k) ? k : '';
    } catch (e) { return ''; }
  }
  /* 带 srv 的 topic 把「同服务器 + 同房码」写进地址本身：
     不同 srv 或不同 room → 不同 topic，MQTT 层就收不到彼此的消息。 */
  function topicOf(r, srv) {
    var room = normalizeRoom(r);
    return (srv && serverByKey(srv))
      ? 'htmlgamesunite/' + srv + '/room/' + room
      : TOPIC_PREFIX + room;
  }
  function inviteURL(room, file, srv) {
    if (typeof location === 'undefined') return '';
    var p = location.pathname;
    if (file) p = p.replace(/[^/]*$/, file);
    var u = location.origin + p + '?room=' + normalizeRoom(room);
    if (srv && serverByKey(srv)) u += '&srv=' + srv;
    return u;
  }
  function cidNew() {
    try { var a = new Uint32Array(1); crypto.getRandomValues(a); return 'yb' + a[0].toString(36); }
    catch (e) { return 'yb' + Math.random().toString(36).slice(2, 10); }
  }

  /* ---------- 浏览器可见的本地 IP（零外部请求） ----------
     用不带 iceServers 的 RTCPeerConnection 收集 typ host 候选地址。
     现代浏览器常返回 mDNS 的 *.local 以隐藏真实局域网 IP，这是浏览器隐私策略，
     纯静态站无法拿到真实公网 IP（那需要 STUN / IP-echo 这类第三方服务）。 */
  function localIP() {
    return new Promise(function (resolve) {
      if (typeof RTCPeerConnection === 'undefined') { resolve(''); return; }
      var pc = null, done = false, best = '';
      var finish = function (v) {
        if (done) return; done = true;
        try { if (pc) pc.close(); } catch (e) {}
        resolve(v || best || '');
      };
      try { pc = new RTCPeerConnection({ iceServers: [] }); }
      catch (e) { resolve(''); return; }
      pc.onicecandidate = function (ev) {
        if (!ev.candidate) { finish(best); return; }
        var c = ev.candidate.candidate || '';
        if (!/typ host/i.test(c)) return;
        var m = /(\d{1,3}(?:\.\d{1,3}){3}|[0-9a-f:]+|[0-9a-z-]+\.local)/i.exec(c);
        if (!m) return;
        var v = m[1];
        if (!best || (/\.local$/i.test(best) && !/\.local$/i.test(v))) best = v;
        if (/^\d{1,3}(?:\.\d{1,3}){3}$/.test(v)) finish(v);
      };
      pc.onicegatheringstatechange = function () {
        if (pc.iceGatheringState === 'complete') finish(best);
      };
      try {
        pc.createDataChannel('hgu');
        pc.createOffer().then(function (o) { return pc.setLocalDescription(o); })
          .catch(function () { finish(best); });
      } catch (e) { finish(best); }
      setTimeout(function () { finish(best); }, 4000);
    });
  }

  /* ============================================================
   * join(room, opts) → Promise<session>
   *   opts.srv        指定服务器 key：只连它，不通就失败（★ 自选服务器）
   *   opts.role       'host' | 'guest'，随 hello/hb 广播给房间成员
   *   opts.onStatus(code, text)  code: 'connecting' | 'online' | 'bad' | 'closed'
   *   opts.onMessage(msg)        msg: {id, k, srv, room, role, ip, ...}（过滤自己）
   *   opts.onLog(text)           可选，逐条日志
   *   opts.timeout               单个中继超时毫秒，默认 6000
   *
   * session = { room, id, topic, broker, srv, role, ip,
   *             send(k,t), raw(obj), announce(k), close(), state() }
   * 连上自动广播 hello，之后每 8s 广播 hb，close() 前广播 bye。
   * ============================================================ */
  function join(room, opts) {
    opts = opts || {};
    var r = normalizeRoom(room);
    if (r.length !== 6) return Promise.reject(new Error('房间号必须是 6 位数字'));
    var srv = serverByKey(opts.srv) ? opts.srv : '';
    var list = srv ? [serverByKey(srv)] : SERVERS;
    var onStatus = opts.onStatus || function () {};
    var onMessage = opts.onMessage || function () {};
    var onLog = opts.onLog || function () {};
    var timeout = opts.timeout || 6000;

    var id = cidNew(), topic = topicOf(r, srv), idx = 0;
    var ws = null, state = 'connecting', pingT = null, hbT = null;
    var closed = false, settled = false;

    function stopPing() { if (pingT) { clearInterval(pingT); pingT = null; } }
    function stopHb() { if (hbT) { clearInterval(hbT); hbT = null; } }
    function startPing() { stopPing(); pingT = setInterval(function () { try { ws.send(MQ.ping()); } catch (e) {} }, 30000); }

    var session = {
      room: r, id: id, topic: topic, broker: '', srv: srv,
      role: opts.role || 'guest', ip: '',
      announce: function (k) {
        if (state !== 'online' || !ws) return false;
        try {
          ws.send(MQ.publish(topic, JSON.stringify({
            id: id, k: k || 'hb', srv: srv || 'auto', room: r,
            role: session.role, ip: session.ip, app: opts.app || ''
          })));
          return true;
        } catch (e) { return false; }
      },
      send: function (k, t) { return session.raw({ k: k, t: t }); },
      raw: function (obj) {
        if (state !== 'online' || !ws) return false;
        try {
          var m = Object.assign({}, obj || {}, { id: id });
          ws.send(MQ.publish(topic, JSON.stringify(m)));
          return true;
        } catch (e) { return false; }
      },
      close: function () {
        if (closed) return;
        closed = true; state = 'closed'; stopPing(); stopHb();
        session.announce('bye');
        try { if (ws) ws.close(); } catch (e) {}
        onStatus('closed', '已断开');
      },
      state: function () { return state; }
    };

    return new Promise(function (resolve, reject) {
      function failAll() {
        state = 'closed'; stopPing(); stopHb();
        onStatus('bad', srv ? ('服务器 ' + serverLabel(srv) + ' 连不上 · 可换一个') : '中继暂时连不上 · 单机照常能玩');
        onLog(srv ? ('连不上 ' + serverLabel(srv) + '，换个服务器或稍后再试。')
                  : (list.length + ' 个公共中继都没连上，可能是网络限制，稍后再试。'));
        reject(new Error('服务器不可用'));
      }
      function tryNext() {
        if (closed) return;
        if (idx >= list.length) { failAll(); return; }
        var server = list[idx++], url = server.url, sock, done = false, timer = null;
        var giveUp = function () {
          if (done || settled) return; done = true;
          clearTimeout(timer);
          try { sock.close(); } catch (e) {}
          tryNext();
        };
        try { sock = new WebSocket(url, 'mqtt'); }
        catch (e) { tryNext(); return; }
        sock.binaryType = 'arraybuffer';
        timer = setTimeout(giveUp, timeout);
        onStatus('connecting', '正在握手 · ' + serverLabel(server.key) + ' (' + host(url) + ')');
        sock.onopen = function () {
          try { sock.send(MQ.connect(id)); } catch (e) { giveUp(); }
        };
        sock.onmessage = function (ev) {
          var pkts; try { pkts = MQ.parse(ev.data); } catch (e) { return; }
          for (var i = 0; i < pkts.length; i++) {
            var p = pkts[i];
            if (p.type === 'connack') {
              if (p.code !== 0) { giveUp(); return; }
              settled = true; done = true; clearTimeout(timer);
              ws = sock; state = 'online'; session.broker = host(url);
              onStatus('online', '已连接 · ' + serverLabel(server.key) + ' (' + host(url) + ')');
              try {
                sock.send(MQ.subscribe(topic, 1));
                session.announce('hello');   // 先发，游戏侧靠它仲裁先后手
              } catch (e) {}
              startPing();
              stopHb();
              hbT = setInterval(function () { session.announce('hb'); }, 8000);
              onLog('连上了 ' + serverLabel(server.key) + '，房间 ' + r + ' 已就绪');
              /* 异步补一次本地 IP，供成员列表展示；不改已有消息格式 */
              localIP().then(function (ip) {
                if (ip && !closed && state === 'online') { session.ip = ip; session.announce('ip'); }
              });
              resolve(session);
              return;
            }
            if (p.type === 'publish') {
              var m; try { m = JSON.parse(p.data); } catch (e) { continue; }
              if (!m || m.id === id) continue;
              onMessage(m, p.topic);
              /* 有人刚进房：已在房的人立刻补一次 hb，让对方马上看到自己。
                 只对 hello 回应、hb 不再触发，故不会形成消息风暴。 */
              if (m.k === 'hello' && state === 'online' && !closed) {
                setTimeout(function () { session.announce('hb'); }, 80);
              }
            }
          }
        };
        sock.onerror = giveUp;
        sock.onclose = function () {
          if (!settled) { giveUp(); return; }
          if (!closed && state === 'online') {
            state = 'closed'; stopPing(); stopHb();
            onStatus('bad', '连接已断开 · 可重新连接');
            onLog('连接断开了，重新连接即可。');
          }
        };
      }
      onStatus('connecting', srv ? ('连接 ' + serverLabel(srv) + '…') : '连接中…逐个试公共中继');
      tryNext();
    });
  }

  /* 指定服务器入口：大厅用这个，双方选同一个才互通 */
  function joinOn(srv, room, opts) {
    return join(room, Object.assign({}, opts || {}, { srv: srv }));
  }

  /* ============================================================
   * joinInvite(opts) —— 给「游戏 HTML」用的唯一推荐入口
   *   只读邀请链接 ?room=xxxxxx 与 ?srv=key：
   *   有 srv → 只连该服务器、topic 带服务器；没有 → 保持旧版自动轮换。
   *   ★ 绝不生成房间号 ★（造号只准首页大厅「创建房间」做）
   * ============================================================ */
  function joinInvite(opts) {
    var r = roomFromURL();
    if (!/^\d{6}$/.test(r)) return Promise.resolve(null);
    return join(r, Object.assign({}, opts || {}, { srv: serverOfURL() }));
  }

  return {
    version: '2.0',
    MQ: MQ,
    SERVERS: SERVERS,
    RELAYS: RELAYS,
    TOPIC_PREFIX: TOPIC_PREFIX,
    join: join,
    joinOn: joinOn,                // ★ 大厅用：指定服务器 ★
    joinInvite: joinInvite,        // ★ 游戏用：只读邀请链接 ★
    topicOf: topicOf,
    normalizeRoom: normalizeRoom,
    roomFromURL: roomFromURL,
    serverOfURL: serverOfURL,
    serverByKey: serverByKey,
    serverLabel: serverLabel,
    inviteURL: inviteURL,
    localIP: localIP,
    newRoomForLobby: randomRoom    // 仅 index.html 大厅「创建房间」调用
  };
});
