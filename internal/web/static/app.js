'use strict';

(function () {
  var state = {
    info: { version: '', driver: '', snapshots: false },
    identities: [],
    volumes: [],
    volumeErrors: [],
    filterIdentity: '',
    filterStatus: '',
    search: ''
  };
  var main = document.getElementById('main');

  // ---- helpers ----------------------------------------------------------------------------------

  function el(tag, attrs, children) {
    var e = document.createElement(tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) {
        var v = attrs[k];
        if (v === null || v === undefined || v === false) return;
        if (k === 'class') e.className = v;
        else if (k === 'text') e.textContent = v;
        else if (k.slice(0, 2) === 'on') e.addEventListener(k.slice(2), v);
        else e.setAttribute(k, v === true ? '' : v);
      });
    }
    (children || []).forEach(function (c) {
      if (c === null || c === undefined || c === false) return;
      e.appendChild(typeof c === 'string' ? document.createTextNode(c) : c);
    });
    return e;
  }

  function enc(s) { return encodeURIComponent(s); }

  // show replaces the children of parent with nodes, skipping the null ones (replaceChildren would
  // print them as "null").
  function show(parent) {
    parent.replaceChildren.apply(parent, Array.prototype.slice.call(arguments, 1).filter(function (n) { return n !== null && n !== undefined && n !== false; }));
  }

  function formatBytes(n) {
    if (n === 0) return '0 B';
    if (!n || n < 0) return '—';
    var units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
    var i = 0;
    while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
    return (i === 0 ? String(n) : n.toFixed(n >= 100 ? 0 : n >= 10 ? 1 : 2)) + ' ' + units[i];
  }

  function formatDate(s, short) {
    if (!s) return '—';
    var d = new Date(s);
    if (isNaN(d.getTime()) || d.getFullYear() < 1971) return '—';
    return short ? d.toLocaleDateString(undefined, { dateStyle: 'medium' })
      : d.toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' });
  }

  // A cell's secondary line.
  function sub(text, cls) { return el('div', { class: 'sub' + (cls ? ' ' + cls : ''), text: text }); }

  function dash(v) { return v ? String(v) : '—'; }

  function badge(text, cls) { return el('span', { class: 'badge ' + (cls || ''), text: text }); }

  // The status of a volume: orphan (deletable), provisioning (about to get its PV) or shared (not
  // owned by its identity).
  function statusBadges(v) {
    var out = [];
    if (v.status === 'deleted') out.push(badge('deleting', 'missing'));
    else if (v.status === 'expired') out.push(badge('expired', 'warn'));
    if (v.orphan) out.push(badge('orphan', 'orphan'));
    if (v.provisioning) {
      var b = badge('provisioning', 'info');
      b.title = v.provisioning;
      out.push(b);
    }
    if (v.role && v.role !== 'owner') {
      var r = badge('shared: ' + v.role);
      r.title = 'Shared with the identity by another account: only its owner deletes it';
      out.push(r);
    }
    return out;
  }

  function bar(used, total) {
    var pct = total > 0 ? Math.min(100, Math.max(0, used / total * 100)) : 0;
    var fill = el('span', { class: 'bar-fill' + (pct >= 95 ? ' full' : pct >= 80 ? ' hi' : '') });
    fill.style.width = pct.toFixed(1) + '%';
    var label = total > 0 ? formatBytes(used) + ' / ' + formatBytes(total) + ' (' + Math.round(pct) + '%)' : formatBytes(used);
    return el('div', { class: 'bar' }, [el('span', { class: 'bar-track' }, [fill]), el('span', { class: 'bar-label', text: label })]);
  }

  function usedCell(v) {
    if (!v.used && !v.capacity) return el('span', { class: 'none', text: '—' });
    return bar(v.used, v.capacity);
  }

  // usage is the share of its reservation a volume uses, 0 without one.
  function usage(v) { return v.capacity > 0 ? v.used / v.capacity : 0; }

  // The attention filters of the volume list: what an administrator comes to look for.
  var statusFilters = [
    { id: 'orphan', label: 'Orphan', test: function (v) { return v.orphan; } },
    { id: 'full', label: 'Near full', test: function (v) { return usage(v) >= 0.8; } },
    { id: 'provisioning', label: 'Provisioning', test: function (v) { return !!v.provisioning; } },
    { id: 'deleting', label: 'Deleting', test: function (v) { return v.status === 'deleted'; } },
    { id: 'shared', label: 'Shared', test: function (v) { return !!v.role && v.role !== 'owner'; } }
  ];

  function loading(text) {
    return el('div', { class: 'state' }, [el('span', { class: 'spinner' }), text || 'Loading…']);
  }
  function emptyState(text) { return el('div', { class: 'state', text: text }); }
  function errorState(msg, retry) {
    return el('div', { class: 'state error' }, [
      el('p', { text: msg }),
      retry ? el('button', { type: 'button', class: 'btn', text: 'Retry', onclick: retry }) : null
    ]);
  }

  function toast(msg, isError) {
    var t = el('div', { class: 'toast' + (isError ? ' error' : ''), role: isError ? 'alert' : 'status', text: msg });
    document.getElementById('toasts').appendChild(t);
    setTimeout(function () { t.remove(); }, isError ? 8000 : 4000);
  }

  function api(method, path, body) {
    var opts = { method: method, headers: { 'Accept': 'application/json' }, credentials: 'same-origin' };
    if (method !== 'GET') {
      opts.headers['X-Retycfs-Web'] = '1';
      if (body !== undefined) {
        opts.headers['Content-Type'] = 'application/json';
        opts.body = JSON.stringify(body);
      }
    }
    return fetch(path, opts).then(function (res) {
      if (res.status === 204) return null;
      return res.text().then(function (text) {
        var data = null;
        if (text) { try { data = JSON.parse(text); } catch (e) { data = null; } }
        if (!res.ok) {
          var msg = (data && data.error) || text.slice(0, 200) || res.statusText;
          var err = new Error(msg);
          err.status = res.status;
          throw err;
        }
        return data;
      });
    });
  }

  // ---- confirmation dialog ----------------------------------------------------------------------

  var dlg = document.getElementById('confirm-dialog');
  var dlgInput = document.getElementById('confirm-input');
  var dlgOk = document.getElementById('confirm-ok');
  var dlgAction = null;

  // opts: title, text, okLabel, typed (string the user must retype, optional), run (function returning a promise)
  function confirmDialog(opts) {
    document.getElementById('confirm-title').textContent = opts.title;
    document.getElementById('confirm-text').textContent = opts.text;
    dlgOk.textContent = opts.okLabel || 'Confirm';
    var typedBox = document.getElementById('confirm-typed');
    dlgInput.value = '';
    if (opts.typed) {
      typedBox.hidden = false;
      document.getElementById('confirm-label').textContent = 'Type "' + opts.typed + '" to confirm:';
      dlgOk.disabled = true;
    } else {
      typedBox.hidden = true;
      dlgOk.disabled = false;
    }
    dlgAction = opts;
    dlg.showModal();
    if (opts.typed) dlgInput.focus();
  }

  dlgInput.addEventListener('input', function () {
    dlgOk.disabled = !dlgAction || dlgInput.value.trim() !== dlgAction.typed;
  });
  document.getElementById('confirm-cancel').addEventListener('click', function () { dlg.close(); });
  document.getElementById('confirm-form').addEventListener('submit', function (ev) {
    ev.preventDefault();
    var a = dlgAction;
    if (!a || dlgOk.disabled) return;
    dlgOk.disabled = true;
    a.run().then(function () { dlg.close(); }, function (err) {
      dlg.close();
      toast(err.message, true);
    });
  });
  dlg.addEventListener('close', function () { dlgAction = null; });

  // ---- data loading -----------------------------------------------------------------------------

  function loadInfo() {
    return api('GET', '/api/info').then(function (i) {
      state.info = i || state.info;
      document.getElementById('version').textContent = state.info.version || '';
      document.getElementById('driver-name').textContent = state.info.driver || '';
      document.getElementById('tab-snapshots').hidden = !state.info.snapshots;
    }).catch(function () { /* the version is cosmetic */ });
  }

  function loadIdentities() {
    return api('GET', '/api/identities').then(function (list) { state.identities = list || []; });
  }

  function loadVolumes() {
    return api('GET', '/api/volumes').then(function (r) {
      state.volumes = (r && r.volumes) || [];
      state.volumeErrors = (r && r.errors) || [];
    });
  }

  // ---- views ------------------------------------------------------------------------------------

  function identityLabel(id) {
    var found = state.identities.filter(function (i) { return i.id === id; })[0];
    if (found && found.kind === 'tenant') return found.namespace || id;
    if (found && found.kind === 'cluster') return 'cluster';
    return id;
  }

  function th(text, num) { return el('th', { class: num ? 'num' : '', text: text }); }

  function pageHead(title, subtitle, extra) {
    return el('div', { class: 'page-head' }, [
      el('div', {}, [el('h1', { text: title }), subtitle ? el('p', { class: 'subtitle', text: subtitle }) : null])
    ].concat(extra || []));
  }

  var volumesSubtitle = 'Storage spaces of the driver\u2019s identities, matched with the cluster\u2019s PersistentVolumes.';

  function volumesView() {
    main.replaceChildren(pageHead('Volumes', volumesSubtitle), loading());
    Promise.all([loadIdentities().catch(function () { state.identities = []; }), loadVolumes()]).then(renderVolumes, function (err) {
      main.replaceChildren(pageHead('Volumes', volumesSubtitle), errorState(err.message, route));
    });
  }

  // overview is the signature of the volume list: the totals, and one filter per thing that needs
  // attention, with its count.
  function overview(onChange) {
    var vols = state.volumes;
    var used = 0, reserved = 0;
    vols.forEach(function (v) { if (v.status !== 'deleted') { used += v.used || 0; reserved += v.capacity || 0; } });
    var chips = el('div', { class: 'chips', role: 'group', 'aria-label': 'Filter by status' });
    function chip(id, label, n) {
      var c = el('button', { type: 'button', class: 'chip' + (state.filterStatus === id ? ' active' : '') + (id && n ? ' has' : ''),
        'aria-pressed': state.filterStatus === id ? 'true' : 'false', 'data-status': id,
        onclick: function () { state.filterStatus = state.filterStatus === id ? '' : id; paint(); onChange(); } },
        [label, el('span', { class: 'chip-count', text: String(n) })]);
      if (id && !n) c.disabled = state.filterStatus !== id;
      return c;
    }
    function paint() {
      chips.replaceChildren.apply(chips, [chip('', 'All', vols.length)].concat(statusFilters.map(function (f) {
        return chip(f.id, f.label, vols.filter(f.test).length);
      })));
    }
    paint();
    return el('section', { class: 'overview', 'aria-label': 'Overview' }, [
      el('div', { class: 'totals' }, [
        el('div', { class: 'total' }, [el('span', { class: 'total-value', text: String(vols.length) }), el('span', { class: 'total-label', text: 'volumes' })]),
        el('div', { class: 'total' }, [el('span', { class: 'total-value', text: formatBytes(used) }), el('span', { class: 'total-label', text: 'used of ' + (reserved ? formatBytes(reserved) + ' reserved' : 'no reservation') })])
      ]),
      chips
    ]);
  }

  function renderVolumes() {
    var select = el('select', { 'aria-label': 'Filter by identity', onchange: function () { state.filterIdentity = select.value; renderRows(); } },
      [el('option', { value: '', text: 'All identities' })].concat(state.identities.map(function (i) {
        return el('option', { value: i.id, text: identityLabel(i.id) + (i.kind === 'tenant' ? '' : ' (' + i.id + ')') });
      })));
    select.value = state.filterIdentity;
    var search = el('input', { type: 'search', class: 'grow', placeholder: 'Search name, claim, PV, StorageClass…', 'aria-label': 'Search', value: state.search,
      oninput: function () { state.search = search.value; renderRows(); } });
    var count = el('span', { class: 'muted' });
    var body = el('div', { class: 'card' });

    var warnings = state.volumeErrors.map(function (e) {
      return el('div', { class: 'alert warn', role: 'status', text: 'Identity ' + identityLabel(e.identity) + ': ' + e.error });
    });

    function matches(v) {
      if (state.filterIdentity && v.identity !== state.filterIdentity) return false;
      var f = statusFilters.filter(function (x) { return x.id === state.filterStatus; })[0];
      if (f && !f.test(v)) return false;
      var q = state.search.trim().toLowerCase();
      if (!q) return true;
      return [v.name, v.spaceID, v.pvc && v.pvc.namespace + '/' + v.pvc.name, v.pv && v.pv.name, v.pv && v.pv.storageClass]
        .some(function (s) { return s && String(s).toLowerCase().indexOf(q) !== -1; });
    }

    function renderRows() {
      var list = state.volumes.filter(matches);
      count.textContent = list.length + ' of ' + state.volumes.length + ' volumes';
      if (!list.length) {
        body.replaceChildren(emptyState(state.volumes.length ? 'No volume matches the filters.' : 'No volume yet: the driver\u2019s identities own no storage space.'));
        return;
      }
      var rows = list.map(function (v) {
        var tr = el('tr', { class: 'clickable' + (v.status === 'deleted' ? ' dim' : ''), tabindex: '0', role: 'link',
          'aria-label': 'Volume ' + (v.name || v.spaceID) }, [
          el('td', { class: 'wrap' }, [el('span', { class: 'primary', text: dash(v.name) }), sub(v.spaceID, 'mono')]),
          el('td', { class: 'wrap' }, v.pvc
            ? [el('span', { class: 'mono', text: v.pvc.namespace + '/' + v.pvc.name }), v.pv ? sub(v.pv.name, 'mono') : null]
            : [el('span', { class: 'none', text: v.pv ? 'unclaimed' : '—' }), v.pv ? sub(v.pv.name, 'mono') : null]),
          el('td', {}, [el('span', { text: identityLabel(v.identity) }), v.pv && v.pv.storageClass ? sub(v.pv.storageClass) : null]),
          el('td', { class: 'usage' }, [usedCell(v)]),
          el('td', { class: 'num', title: formatDate(v.createdAt), text: formatDate(v.createdAt, true) }),
          el('td', { class: 'badges' }, statusBadges(v))
        ]);
        var go = function () { location.hash = '#/volumes/' + enc(v.identity) + '/' + enc(v.spaceID); };
        tr.addEventListener('click', go);
        tr.addEventListener('keydown', function (ev) { if (ev.key === 'Enter') go(); });
        return tr;
      });
      body.replaceChildren(el('div', { class: 'table-wrap' }, [el('table', { class: 'vol-table' }, [
        el('thead', {}, [el('tr', {}, [th('Volume'), th('Claim'), th('Identity'), th('Usage'), th('Created', true), th('Status')])]),
        el('tbody', {}, rows)
      ])]));
    }

    main.replaceChildren.apply(main, [pageHead('Volumes', volumesSubtitle)].concat(warnings, [
      overview(renderRows), el('div', { class: 'toolbar' }, [select, search, count]), body]));
    renderRows();
  }

  function volumeKey(identity, spaceID) {
    return state.volumes.filter(function (v) { return v.identity === identity && v.spaceID === spaceID; })[0];
  }

  function detailView(identity, spaceID) {
    main.replaceChildren(loading());
    var pre = state.volumes.length ? Promise.resolve() : loadVolumes().then(loadIdentities);
    pre.then(function () {
      var v = volumeKey(identity, spaceID);
      if (!v) {
        // the cached list may be stale: reload once
        return loadVolumes().then(function () { return volumeKey(identity, spaceID); });
      }
      return v;
    }).then(function (v) {
      if (!v) {
        // Not found, or not listed because the identity's listing failed: say which.
        var failed = state.volumeErrors.filter(function (e) { return e.identity === identity; })[0];
        main.replaceChildren(crumb(), failed
          ? errorState('The storage spaces of identity ' + identityLabel(identity) + ' could not be listed: ' + failed.error, route)
          : errorState('Volume not found: it may have been deleted.'));
        return;
      }
      renderDetail(v);
    }, function (err) {
      main.replaceChildren(crumb(), errorState(err.message, route));
    });
  }

  function crumb() {
    return el('div', { class: 'crumb' }, [el('a', { href: '#/volumes', text: '← Volumes' })]);
  }

  function renderDetail(v) {
    var membersBox = el('div', { class: 'card' });
    var snapsBox = state.info.snapshots ? el('div', { class: 'card' }) : null;
    var base = '/api/identities/' + enc(v.identity) + '/spaces/' + enc(v.spaceID);

    var deleteBtn = el('button', { type: 'button', class: 'btn danger', text: 'Delete storage space', disabled: !v.orphan,
      title: v.orphan ? '' : 'Only an orphan storage space can be deleted: owned by the identity, and no volume uses it nor is about to',
      onclick: function () {
        confirmDialog({
          title: 'Delete storage space',
          text: 'This permanently deletes the storage space and every file in it. This cannot be undone.',
          typed: v.spaceID, okLabel: 'Delete',
          run: function () {
            return api('DELETE', base + '?confirm=' + enc(v.spaceID)).then(function () {
              toast('Storage space deleted.');
              state.volumes = [];
              location.hash = '#/volumes';
            });
          }
        });
      } });

    function props(pairs) {
      return el('dl', { class: 'props' }, pairs.reduce(function (acc, p) {
        return acc.concat([el('dt', { text: p[0] }), el('dd', { class: p[2] || '' }, [p[1] && p[1].nodeType ? p[1] : document.createTextNode(dash(p[1]))])]);
      }, []));
    }
    var facts = el('div', { class: 'facts' }, [
      el('section', { class: 'card' }, [el('div', { class: 'card-head' }, [el('h2', { text: 'Retyc' })]), el('div', { class: 'card-body' }, [props([
        ['Storage space', v.spaceID, 'mono'],
        ['Identity', identityLabel(v.identity) === v.identity ? v.identity : identityLabel(v.identity) + ' \u00b7 ' + v.identity],
        ['Role', v.role],
        ['Status', v.status || 'active'],
        ['Usage', usedCell(v)],
        ['Reservation', v.capacity ? formatBytes(v.capacity) : 'none (owner\u2019s plan)'],
        ['Created', formatDate(v.createdAt)]
      ])])]),
      el('section', { class: 'card' }, [el('div', { class: 'card-head' }, [el('h2', { text: 'Kubernetes' })]), el('div', { class: 'card-body' }, [props([
        ['Claim', v.pvc ? v.pvc.namespace + '/' + v.pvc.name : '', 'mono'],
        ['PersistentVolume', v.pv ? v.pv.name : '', 'mono'],
        ['Phase', v.pv && v.pv.phase],
        ['StorageClass', v.pv && v.pv.storageClass],
        ['Reclaim policy', v.pv && v.pv.reclaimPolicy]
      ])])])
    ]);

    show(main, crumb(),
      el('div', { class: 'title-row' }, [el('h1', { text: dash(v.name) })].concat(statusBadges(v), [el('span', { class: 'spacer' }), v.orphan ? deleteBtn : null])),
      v.orphan ? el('div', { class: 'alert warn', text: 'No PersistentVolume uses this storage space: it can be deleted.' }) : null,
      v.provisioning ? el('div', { class: 'alert', text: 'This storage space is ' + v.provisioning + '.' }) : null,
      v.status === 'deleted' ? el('div', { class: 'alert', text: 'This storage space is being deleted: the Retyc API purges it in the background.' }) : null,
      facts, membersBox, snapsBox);

    if (v.status === 'deleted') {
      membersBox.remove();
      if (snapsBox) snapsBox.remove();
      return;
    }
    loadMembers();
    if (snapsBox) loadSnapshots();

    function loadMembers() {
      membersBox.replaceChildren(el('div', { class: 'card-head' }, [el('h2', { text: 'Members' })]), loading());
      api('GET', base + '/members').then(renderMembers, function (err) {
        membersBox.replaceChildren(el('div', { class: 'card-head' }, [el('h2', { text: 'Members' })]), errorState(err.message, loadMembers));
      });
    }

    function renderMembers(members) {
      members = members || [];
      var content;
      if (!members.length) content = emptyState('No member.');
      else content = el('div', { class: 'table-wrap' }, [el('table', {}, [
        el('thead', {}, [el('tr', {}, [th('Email'), th('Name'), th('Role'), th('')])]),
        el('tbody', {}, members.map(function (m) {
          return el('tr', {}, [
            el('td', { class: 'wrap', text: dash(m.email) }),
            el('td', { text: dash(m.name) }),
            el('td', {}, [badge(m.role)]),
            el('td', { class: 'num' }, [m.role === 'owner' ? null : el('button', { type: 'button', class: 'btn small danger-outline', text: 'Remove', onclick: function () {
              confirmDialog({
                title: 'Remove member',
                text: 'Remove ' + (m.email || m.userID) + ' from this storage space?',
                okLabel: 'Remove',
                run: function () {
                  return api('DELETE', base + '/members/' + enc(m.userID)).then(function () { toast('Member removed.'); loadMembers(); });
                }
              });
            } })])
          ]);
        }))
      ])]);

      var email = el('input', { type: 'email', placeholder: 'user@example.com', required: true, 'aria-label': 'Email' });
      var role = el('select', { 'aria-label': 'Role' }, ['viewer', 'editor', 'admin'].map(function (r) { return el('option', { value: r, text: r }); }));
      var submit = el('button', { type: 'submit', class: 'btn primary', text: 'Add member' });
      var form = el('form', { class: 'add-form', onsubmit: function (ev) {
        ev.preventDefault();
        submit.disabled = true;
        api('POST', base + '/members', { email: email.value.trim(), role: role.value }).then(function () {
          toast('Member added.');
          loadMembers();
        }, function (err) {
          submit.disabled = false;
          toast(err.message, true);
        });
      } }, [email, role, submit]);

      membersBox.replaceChildren(el('div', { class: 'card-head' }, [el('h2', { text: 'Members (' + members.length + ')' })]), content, form);
    }

    function loadSnapshots() {
      var head = el('div', { class: 'card-head' }, [el('h2', { text: 'Snapshots' })]);
      snapsBox.replaceChildren(head, loading());
      api('GET', base + '/snapshots').then(function (snaps) {
        snaps = snaps || [];
        var content = !snaps.length ? emptyState('No snapshot of this volume.')
          : el('div', { class: 'table-wrap' }, [el('table', {}, [
            el('thead', {}, [el('tr', {}, [th('Snapshot'), th('Created', true), th('Size', true), th('Used by'), th('')])]),
            el('tbody', {}, snaps.map(function (s) { return snapshotRow(s, v.identity, false, loadSnapshots); }))
          ])]);
        show(snapsBox, el('div', { class: 'card-head' }, [el('h2', { text: 'Snapshots (' + snaps.length + ')' })]), content, snapshotForm());
      }, function (err) {
        snapsBox.replaceChildren(head, errorState(err.message, loadSnapshots));
      });
    }

    // snapshotForm takes a snapshot of the volume, outside Kubernetes.
    function snapshotForm() {
      var name = el('input', { type: 'text', placeholder: 'Snapshot name, e.g. before-upgrade', 'aria-label': 'Snapshot name',
        required: true, maxlength: '100', autocomplete: 'off', spellcheck: 'false' });
      var submit = el('button', { type: 'submit', class: 'btn primary', text: 'Take snapshot' });
      return el('form', { class: 'add-form', onsubmit: function (ev) {
        ev.preventDefault();
        submit.disabled = true;
        api('POST', base + '/snapshots', { name: name.value.trim() }).then(function () {
          toast('Snapshot taken.');
          loadSnapshots();
        }, function (err) {
          toast(err.message, true);
          submit.disabled = false;
        });
      } }, [name, submit, el('p', { class: 'form-hint', text: 'Taken outside Kubernetes: no VolumeSnapshot will use it, so it is listed as an orphan.' })]);
    }
  }

  // snapshotRow is a snapshot in a table; withVolume adds the column of its volume. onDeleted runs
  // once it is deleted.
  function snapshotRow(s, identity, withVolume, onDeleted) {
    var del = null;
    if (s.orphan) del = el('button', { type: 'button', class: 'btn small danger-outline', text: 'Delete', onclick: function () {
      confirmDialog({
        title: 'Delete snapshot',
        text: 'This permanently deletes the snapshot ' + (s.name || s.snapshotID) + '. This cannot be undone.',
        typed: s.snapshotID, okLabel: 'Delete',
        run: function () {
          return api('DELETE', '/api/identities/' + enc(identity) + '/snapshots/' + enc(s.snapshotID) + '?confirm=' + enc(s.snapshotID))
            .then(function () { toast('Snapshot deleted.'); onDeleted(); });
        }
      });
    } });
    var volume = null;
    if (withVolume) {
      var link = el('a', { href: '#/volumes/' + enc(identity) + '/' + enc(s.spaceID), text: dash(s.spaceName) });
      volume = el('td', { class: 'wrap' }, [link, sub(identityLabel(identity))]);
    }
    return el('tr', {}, [
      el('td', { class: 'wrap' }, [el('span', { class: 'primary', text: dash(s.name) }), sub(s.snapshotID, 'mono')]),
      volume,
      el('td', { class: 'num', title: formatDate(s.createdAt), text: formatDate(s.createdAt) }),
      el('td', { class: 'num', text: formatBytes(s.size) }),
      el('td', { class: 'wrap' }, s.volumeSnapshotContent
        ? [el('span', { class: 'mono', text: s.volumeSnapshotContent })]
        : [badge('orphan', 'orphan'), sub('taken outside Kubernetes, or its VolumeSnapshot is gone')]),
      el('td', { class: 'num' }, [del])
    ]);
  }

  var snapshotsSubtitle = 'Snapshots of the storage spaces. Those a VolumeSnapshot uses are deleted with it, from Kubernetes.';

  function snapshotsView() {
    main.replaceChildren(pageHead('Snapshots', snapshotsSubtitle), loading());
    if (!state.info.snapshots) {
      main.replaceChildren(pageHead('Snapshots', snapshotsSubtitle), el('div', { class: 'card' }, [emptyState('Snapshots are disabled (snapshots.enabled in the chart).')]));
      return;
    }
    Promise.all([loadIdentities().catch(function () { state.identities = []; }), api('GET', '/api/snapshots')]).then(function (r) {
      var res = r[1] || {};
      var snaps = res.snapshots || [];
      var warnings = (res.errors || []).map(function (e) {
        return el('div', { class: 'alert warn', role: 'status', text: 'Identity ' + identityLabel(e.identity) + ': ' + e.error });
      });
      var orphans = snaps.filter(function (s) { return s.orphan; }).length;
      var size = snaps.reduce(function (n, s) { return n + (s.size || 0); }, 0);
      var body = !snaps.length ? emptyState('No snapshot yet. Take one from a volume, or with a VolumeSnapshot.')
        : el('div', { class: 'table-wrap' }, [el('table', { class: 'snap-table' }, [
          el('thead', {}, [el('tr', {}, [th('Snapshot'), th('Volume'), th('Created', true), th('Size', true), th('Used by'), th('')])]),
          el('tbody', {}, snaps.map(function (s) { return snapshotRow(s, s.identity, true, route); }))
        ])]);
      show.apply(null, [main, pageHead('Snapshots', snapshotsSubtitle)].concat(warnings, [
        el('section', { class: 'overview', 'aria-label': 'Overview' }, [el('div', { class: 'totals' }, [
          el('div', { class: 'total' }, [el('span', { class: 'total-value', text: String(snaps.length) }), el('span', { class: 'total-label', text: 'snapshots' })]),
          el('div', { class: 'total' }, [el('span', { class: 'total-value', text: formatBytes(size) }), el('span', { class: 'total-label', text: 'held' })]),
          el('div', { class: 'total' }, [el('span', { class: 'total-value', text: String(orphans) }), el('span', { class: 'total-label', text: 'orphans' })])
        ])]),
        el('div', { class: 'card' }, [body])]));
    }, function (err) {
      main.replaceChildren(pageHead('Snapshots', snapshotsSubtitle), errorState(err.message, route));
    });
  }

  // The enrollment of an identity: phase and machine, and while it awaits approval the fingerprint
  // to compare, the approval link (https only) and the expiry.
  // While it awaits approval: the fingerprint to compare and the approval link, the expiry in the
  // tooltip. Once approved: the machine, linked to the machines page of Retyc.
  function enrollment(i) {
    if (i.fingerprint && i.state === 'pending') {
      var approve = i.approvalURI && /^https:\/\//i.test(i.approvalURI)
        ? el('a', { href: i.approvalURI, target: '_blank', rel: 'noopener noreferrer', text: 'Approve \u2197' }) : null;
      return [el('div', { class: 'enroll-line', title: i.expiresAt ? 'Expires ' + formatDate(i.expiresAt) : '' },
        [el('code', { class: 'fingerprint', title: 'Fingerprint: compare it with the one Retyc shows', text: i.fingerprint }), approve])];
    }
    if (i.machineID) {
      var machines = state.info.machinesURL;
      return [machines && /^https?:\/\//i.test(machines)
        ? el('a', { class: 'mono', href: machines, target: '_blank', rel: 'noopener noreferrer', title: 'Machine ' + i.machineID + ', in Retyc', text: i.machineID + ' \u2197' })
        : el('span', { class: 'mono', text: i.machineID })];
    }
    return [el('span', { class: 'none', text: '—' })];
  }

  var identitiesSubtitle = 'Machine accounts the driver acts as: the cluster\u2019s, and one per tenant namespace.';

  function identitiesView() {
    main.replaceChildren(pageHead('Identities', identitiesSubtitle), loading());
    loadIdentities().then(function () {
      if (!state.identities.length) {
        main.replaceChildren(pageHead('Identities', identitiesSubtitle), el('div', { class: 'card' }, [emptyState('No identity: enroll the driver with a RetycIdentity.')]));
        return;
      }
      var rows = state.identities.map(function (i) {
        var q = i.quota;
        // A click opens the volumes of the identity: #/volumes/<id> sets the filter.
        var go = function (ev) {
          if (ev.target.closest('a')) return; // the approval link
          location.hash = '#/volumes/' + enc(i.id);
        };
        return el('tr', { class: 'clickable', tabindex: '0', role: 'link', 'aria-label': 'Volumes of ' + identityLabel(i.id),
          onclick: go, onkeydown: function (ev) { if (ev.key === 'Enter') go(ev); } }, [
          el('td', {}, [el('span', { class: 'primary', text: i.kind === 'tenant' ? i.namespace : 'cluster' }),
            sub(i.kind === 'tenant' ? 'tenant' : 'cluster-wide'), i.secret ? sub(i.secret, 'mono') : sub('identity directory')]),
          el('td', { class: 'mono nowrap', text: dash(i.organizationID) }),
          el('td', { class: 'state-cell', title: [i.message, i.error].filter(Boolean).join('\n') }, [badge(i.state, i.state),
            // The reason stays in sight only when something is wrong, on one line.
            i.state === 'error' || i.state === 'missing' ? sub(i.error || i.message, 'error-text clip') : null]),
          el('td', { class: 'wrap' }, enrollment(i)),
          el('td', { class: 'usage' }, [q ? bar(q.used, q.total) : el('span', { class: 'none', text: '—' })])
        ]);
      });
      main.replaceChildren(pageHead('Identities', identitiesSubtitle), el('div', { class: 'card' }, [el('div', { class: 'table-wrap' }, [el('table', {}, [
        el('thead', {}, [el('tr', {}, [th('Identity'), th('Organization'), th('State'), th('Enrollment'), th('Quota')])]),
        el('tbody', {}, rows)
      ])])]));
    }, function (err) {
      main.replaceChildren(pageHead('Identities', identitiesSubtitle), errorState(err.message, route));
    });
  }

  // ---- routing ----------------------------------------------------------------------------------

  function route() {
    var parts;
    try {
      parts = (location.hash.replace(/^#\/?/, '') || 'volumes').split('/').map(decodeURIComponent);
    } catch (e) {
      parts = ['volumes']; // a malformed hash
    }
    var view = parts[0];
    Array.prototype.forEach.call(document.querySelectorAll('#tabs a'), function (a) {
      a.classList.toggle('active', a.dataset.view === view);
    });
    if (view === 'identities') identitiesView();
    else if (view === 'snapshots') snapshotsView();
    else if (view === 'volumes' && parts.length >= 3) detailView(parts[1], parts[2]);
    else {
      if (view === 'volumes' && parts.length === 2) {
        // #/volumes/<identity>: the list filtered on it; the hash goes back to #/volumes so the
        // filter stays the select's to change.
        state.filterIdentity = parts[1];
        history.replaceState(null, '', '#/volumes');
      }
      volumesView();
    }
  }

  document.getElementById('refresh').addEventListener('click', function () {
    state.volumes = [];
    route();
  });
  window.addEventListener('hashchange', route);

  loadInfo().then(route);
})();
