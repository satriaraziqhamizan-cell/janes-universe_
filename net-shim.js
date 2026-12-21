/* Kampung Piksel: lapisan online memakai Firebase (Realtime Database + Anonymous Auth).
 *
 * Game aslinya memanggil window.claude.use('user' | 'db' | 'room').
 * File ini menyediakan tiga hal itu di atas Firebase, jadi kode game tidak perlu diubah.
 * Kalau firebase-config.js belum diisi atau Firebase gagal dimuat, game otomatis jalan "Mode solo".
 */
(function () {
  'use strict';

  // Kalau sudah ada runtime lain (mis. dibuka sebagai artifact Claude), jangan ditimpa.
  if (window.claude && typeof window.claude.use === 'function') return;

  var CFG = window.KAMPUNG_FIREBASE;
  var SOLO = { use: function () { return Promise.resolve(null); } };

  function configured(c) {
    return !!c &&
      typeof c.apiKey === 'string' && c.apiKey.length > 10 && c.apiKey.indexOf('ISI_') !== 0 &&
      typeof c.databaseURL === 'string' && /^https:\/\//.test(c.databaseURL);
  }

  if (!configured(CFG)) {
    window.claude = SOLO;
    console.info('[Kampung Piksel] firebase-config.js belum diisi, jadi game jalan dalam mode solo.');
    return;
  }
  if (typeof firebase === 'undefined') {
    window.claude = SOLO;
    console.warn('[Kampung Piksel] SDK Firebase gagal dimuat (internet/pemblokir?), jadi game jalan dalam mode solo.');
    return;
  }

  firebase.initializeApp(CFG);
  var auth = firebase.auth();
  var rtdb = firebase.database();
  var ROOT = 'kp';

  function withTimeout(p, ms) {
    return Promise.race([p, new Promise(function (_, rej) { setTimeout(function () { rej(new Error('timeout')); }, ms); })]);
  }

  // ---------- identitas (login anonim, tanpa akun) ----------
  var uidPromise = null;
  function getUid() {
    if (!uidPromise) {
      uidPromise = new Promise(function (resolve, reject) {
        var done = false;
        auth.onAuthStateChanged(function (u) { if (u && !done) { done = true; resolve(u.uid); } });
        auth.signInAnonymously().catch(function (e) { if (!done) { done = true; uidPromise = null; reject(e); } });
      });
    }
    return uidPromise;
  }

  function makeUser(uid) {
    return {
      id: function () { return Promise.resolve(uid); },
      can: function () { return Promise.resolve(true); },
      isOwner: function () { return Promise.resolve(false); },
      canEdit: function () { return Promise.resolve(false); }
    };
  }

  // ---------- database (rumah, buku tamu, papan skor) ----------
  function dbErr(e) {
    var c = e && e.code ? String(e.code) : '';
    if (c === 'PERMISSION_DENIED') return { code: 'permission_denied', message: 'Ditolak oleh aturan database' };
    return { code: 'unavailable', message: (e && e.message) || 'Gagal terhubung' };
  }
  function parseDoc(v) {
    if (!v || typeof v.j !== 'string') return undefined;
    try { var o = JSON.parse(v.j); return (o && typeof o === 'object') ? o : {}; } catch (e) { return {}; }
  }
  function snapOf(id, v) {
    var data = parseDoc(v);
    return { id: id, exists: data !== undefined, data: function () { return data; }, metadata: { fromCache: false } };
  }

  function makeDb(uid) {
    var base = rtdb.ref(ROOT + '/db');
    function enc(obj) {
      var o = (obj && typeof obj.o === 'string') ? obj.o : null; // null berarti kunci dibuang oleh Firebase
      return { j: JSON.stringify(obj), u: uid, o: o };
    }
    function doc(path) {
      var ref = base.child(path);
      var id = path.split('/').pop();
      return {
        id: id,
        get: function () {
          return ref.once('value').then(function (s) { return snapOf(id, s.val()); }, function (e) { throw dbErr(e); });
        },
        set: function (data) {
          return ref.set(enc(data)).then(function () { return null; }, function (e) { throw dbErr(e); });
        },
        update: function (data) {
          return ref.once('value').then(function (s) {
            var cur = parseDoc(s.val()) || {};
            return ref.set(enc(Object.assign({}, cur, data)));
          }).then(function () { return null; }, function (e) { throw dbErr(e); });
        },
        delete: function () {
          return ref.remove().then(function () { return null; }, function (e) { throw dbErr(e); });
        },
        // kunci singkat supaya dua orang tidak merebut rumah yang sama di saat yang sama
        acquire: function (opts) {
          var ttl = (opts && opts.ttlMs) || 5000;
          var lref = rtdb.ref(ROOT + '/locks/' + path.replace(/\//g, '~'));
          return lref.transaction(function (cur) {
            if (cur && typeof cur.exp === 'number' && cur.exp > Date.now() && cur.h !== uid) return; // batal, dipegang orang lain
            return { h: uid, exp: Date.now() + ttl };
          }, undefined, false).then(
            function (r) { return { acquired: !!r.committed }; },
            function (e) { throw dbErr(e); }
          );
        }
      };
    }
    return {
      doc: doc,
      collection: function (name) {
        var ref = base.child(name);
        return {
          onSnapshot: function (cb, onErr) {
            var handler = ref.on('value', function (s) {
              var docs = [];
              s.forEach(function (c) { docs.push(snapOf(c.key, c.val())); });
              cb({ docs: docs, size: docs.length, empty: docs.length === 0, metadata: { fromCache: false } });
            }, function (e) { if (onErr) onErr(dbErr(e)); });
            return function () { ref.off('value', handler); };
          }
        };
      }
    };
  }

  // ---------- room (posisi pemain, chat, acara bersama) ----------
  var ALPHA = 'abcdefghijklmnopqrstuvwxyz0123456789';
  function rid(n) {
    var a = new Uint8Array(n);
    (window.crypto || window.msCrypto).getRandomValues(a);
    var s = '';
    for (var i = 0; i < n; i++) s += ALPHA[a[i] % 36];
    return s;
  }

  var HOT = { x: 1, y: 1, d: 1, mv: 1 }; // bagian yang berubah tiap langkah dikirim terpisah supaya hemat kuota
  var FLUSH_MS = 100;

  function makeChannel(uid, name, peerId) {
    var ref = rtdb.ref(ROOT + '/rooms/' + name);
    var mine = ref.child(peerId);
    var presence = {};
    var wrote = false, closed = false;
    var sentH = null, sentC = null;
    var timer = null, lastFlush = 0;
    var subs = [];
    var valueHandler = null;
    var parsed = {}; // cache: peer -> {c, obj}
    var prevKeys = {};

    function encode(p) {
      var cold = {}, k;
      for (k in p) if (!HOT[k] && p[k] !== undefined) cold[k] = p[k];
      var h = ('x' in p) ? [p.x, p.y, p.d, p.mv].map(function (v) { return typeof v === 'number' && isFinite(v) ? v : 0; }).join('|') : '';
      return { h: h, c: JSON.stringify(cold) };
    }

    function decode(pid, node) {
      var out = {}, k;
      if (typeof node.c === 'string') {
        var pc = parsed[pid];
        if (!pc || pc.c !== node.c) {
          var o = {};
          try { o = JSON.parse(node.c) || {}; } catch (e) { o = {}; }
          pc = parsed[pid] = { c: node.c, obj: o };
        }
        for (k in pc.obj) out[k] = pc.obj[k];
      }
      if (typeof node.h === 'string' && node.h) {
        var a = node.h.split('|');
        out.x = +a[0]; out.y = +a[1]; out.d = +a[2]; out.mv = +a[3];
      }
      return out;
    }

    function selfPeer() {
      var p = {};
      for (var k in presence) p[k] = presence[k];
      return { peer: peerId, by: uid, isMe: true, sameTab: true, kind: 'viewer', guest: false, presence: p };
    }

    function emit(val) {
      var peers = [], joined = [], left = [], updated = [], seen = {};
      var pid;
      for (pid in val) {
        var node = val[pid];
        if (pid === peerId || !node || typeof node !== 'object') continue;
        var peer = { peer: pid, by: node.u || null, isMe: node.u === uid, sameTab: false, kind: 'viewer', guest: false, presence: decode(pid, node) };
        peers.push(peer);
        seen[pid] = 1;
        if (!prevKeys[pid]) joined.push(peer); else updated.push(peer);
      }
      for (pid in prevKeys) if (!seen[pid]) { left.push({ peer: pid }); delete parsed[pid]; }
      prevKeys = seen;
      peers.push(selfPeer());
      var change = { peers: peers, joined: joined, left: left, updated: updated };
      for (var i = 0; i < subs.length; i++) { try { subs[i].fn(change); } catch (e) { console.error(e); } }
    }

    function attach() {
      if (valueHandler || closed) return;
      valueHandler = ref.on('value', function (s) { emit(s.val() || {}); }, function (e) {
        var list = subs.slice(); subs = [];
        list.forEach(function (sub) { if (sub.onClose) { try { sub.onClose(dbErr(e)); } catch (x) { console.error(x); } } });
      });
    }

    function flush() {
      timer = null;
      if (closed) return;
      lastFlush = Date.now();
      var enc = encode(presence);
      var upd = {};
      if (!wrote) {
        try { mine.onDisconnect().remove(); } catch (e) { /* abaikan */ }
        upd.u = uid; upd.h = enc.h; upd.c = enc.c;
      } else {
        if (enc.h !== sentH) upd.h = enc.h;
        if (enc.c !== sentC) upd.c = enc.c;
      }
      if (!Object.keys(upd).length) return;
      wrote = true; sentH = enc.h; sentC = enc.c;
      mine.update(upd).catch(function (e) { console.warn('[Kampung Piksel] presence gagal:', e && e.code); });
    }

    // setelah koneksi putus lalu tersambung lagi, tampilkan diri lagi di room
    rtdb.ref('.info/connected').on('value', function (s) {
      if (s.val() === true && wrote && !closed) {
        try { mine.onDisconnect().remove(); } catch (e) { /* abaikan */ }
        var enc = encode(presence);
        sentH = enc.h; sentC = enc.c;
        mine.set({ u: uid, h: enc.h, c: enc.c }).catch(function () {});
      }
    });

    return {
      presence: function (patch) {
        if (closed) return Promise.resolve();
        if (patch && typeof patch === 'object') for (var k in patch) presence[k] = patch[k];
        if (!timer) timer = setTimeout(flush, Math.max(0, FLUSH_MS - (Date.now() - lastFlush)));
        // kalau ada yang sedang mendengarkan, segera tampilkan diri sendiri juga
        return Promise.resolve();
      },
      onPeers: function (fn, onClose) {
        var sub = { fn: fn, onClose: onClose };
        subs.push(sub);
        attach();
        return function () { subs = subs.filter(function (x) { return x !== sub; }); };
      },
      leave: function () {
        closed = true;
        if (timer) { clearTimeout(timer); timer = null; }
        if (valueHandler) { ref.off('value', valueHandler); valueHandler = null; }
        subs = [];
        try { mine.onDisconnect().cancel(); } catch (e) { /* abaikan */ }
        return mine.remove().then(function () {}, function () {});
      }
    };
  }

  function makeRoom(uid) {
    var peerId = rid(16);
    var lobby = makeChannel(uid, 'lobby', peerId);
    var room = {
      presence: lobby.presence,
      onPeers: lobby.onPeers,
      leave: lobby.leave,
      join: function (name) {
        var safe = String(name || 'x').replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 40);
        return Promise.resolve(makeChannel(uid, safe, peerId));
      }
    };
    window.addEventListener('pagehide', function () {
      try { rtdb.ref(ROOT + '/rooms/lobby/' + peerId).remove(); } catch (e) { /* abaikan */ }
    });
    return room;
  }

  // ---------- pintu masuk ----------
  var cache = {};
  window.claude = {
    use: function (name) {
      if (cache[name]) return cache[name];
      cache[name] = (async function () {
        try {
          var uid = await withTimeout(getUid(), 15000);
          if (name === 'user') return makeUser(uid);
          if (name === 'db') return makeDb(uid);
          if (name === 'room') return makeRoom(uid);
        } catch (e) {
          console.warn('[Kampung Piksel] gagal masuk online (' + name + '):', e && (e.code || e.message));
        }
        return null;
      })();
      return cache[name];
    }
  };
})();
