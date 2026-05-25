/* =========================================================================
   Live Lab — drives the running HelloKafka Spring Boot app
   ========================================================================= */
(function () {
  'use strict';

  // ---------- Helpers ----------
  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

  function escapeHtml(s) {
    return String(s).replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
    })[c]);
  }

  function prettyJson(value) {
    if (value === null || value === undefined) return 'null';
    try {
      return JSON.stringify(value, null, 2);
    } catch (e) {
      return String(value);
    }
  }

  // ---------- Build partition lanes ----------
  $$('.lanes').forEach((row) => {
    const n = parseInt(row.dataset.partitions, 10) || 1;
    for (let i = 0; i < n; i++) {
      const lane = document.createElement('div');
      lane.className = 'lane';
      lane.dataset.partition = String(i);
      lane.innerHTML = `<header>P${i}</header><div class="lane-body"></div>`;
      row.appendChild(lane);
    }
  });

  // ---------- Health card ----------
  async function refreshHealth() {
    const kafkaDot = $('#kafkaDot');
    const kafkaState = $('#kafkaState');
    const meta = $('#healthMeta');
    kafkaDot.className = 'dot';
    kafkaState.textContent = 'checking…';
    try {
      const res = await fetch('/api/health/kafka');
      const body = await res.json();
      if (body && body.success && body.data) {
        kafkaDot.classList.add('ok');
        kafkaState.textContent = 'reachable';
        const d = body.data;
        meta.innerHTML = `
          <div><strong>cluster:</strong> ${escapeHtml(d.clusterId || '?')}</div>
          <div><strong>controller:</strong> broker ${escapeHtml(String(d.controller))}</div>
          <div><strong>nodes:</strong> ${(d.nodes || []).map(escapeHtml).join(', ') || '—'}</div>
          <div><strong>topics:</strong> ${(d.topics || []).length} (${(d.topics || []).map(escapeHtml).join(', ')})</div>
        `;
      } else {
        throw new Error(body && body.message ? body.message : 'unknown');
      }
    } catch (e) {
      kafkaDot.classList.add('err');
      kafkaState.textContent = 'unreachable';
      meta.textContent = e.message || 'Failed to reach /api/health/kafka';
    }
  }
  $('#refreshHealth').addEventListener('click', refreshHealth);
  refreshHealth();
  setInterval(refreshHealth, 30000);

  // ---------- SSE connection ----------
  const counters = {
    total: 0,
    'orders.events': 0,
    'payments.events': 0,
    'notifications.events': 0,
    'orders.events.DLT': 0,
  };
  const counterEls = {
    total: $('#cntTotal'),
    'orders.events': $('#cntOrders'),
    'payments.events': $('#cntPayments'),
    'notifications.events': $('#cntNotifications'),
    'orders.events.DLT': $('#cntDlt'),
  };

  function bumpCounter(topic) {
    counters.total++;
    counterEls.total.textContent = counters.total;
    if (counters.hasOwnProperty(topic)) {
      counters[topic]++;
      counterEls[topic].textContent = counters[topic];
    }
  }

  function laneFor(topic, partition) {
    const row = document.querySelector(`.lanes[data-topic="${CSS.escape(topic)}"]`);
    if (!row) return null;
    return row.querySelector(`.lane[data-partition="${partition}"] .lane-body`);
  }

  function renderEvent(evt) {
    bumpCounter(evt.topic);

    // Drop a card into the right lane
    const lane = laneFor(evt.topic, evt.partition);
    if (lane) {
      const card = document.createElement('div');
      card.className = 'event-card highlight';
      const time = new Date(evt.timestamp).toLocaleTimeString();
      const key = evt.key === null || evt.key === undefined ? '<em>null key</em>' : escapeHtml(evt.key);
      const summary = summarizeValue(evt.value);
      card.innerHTML = `
        <div class="event-head">
          <span class="event-offset">#${evt.offset}</span>
          <span class="event-time">${time}</span>
        </div>
        <div class="event-key">key: <code>${key}</code></div>
        <div class="event-summary">${escapeHtml(summary)}</div>
      `;
      card.title = prettyJson(evt.value);
      lane.appendChild(card);
      // Trim to last 30 to keep DOM small
      while (lane.children.length > 30) lane.removeChild(lane.firstChild);
      lane.scrollTop = lane.scrollHeight;
      setTimeout(() => card.classList.remove('highlight'), 900);
    }

    // Raw log
    const log = $('#rawLog');
    const empty = log.querySelector('.raw-empty');
    if (empty) empty.remove();
    const line = document.createElement('details');
    line.className = `raw-line topic-${evt.topic.replace(/\W+/g, '-')}`;
    const ts = new Date(evt.timestamp).toLocaleTimeString();
    line.innerHTML = `
      <summary>
        <span class="raw-topic">${escapeHtml(evt.topic)}</span>
        <span class="raw-pp">P${evt.partition} @ ${evt.offset}</span>
        <span class="raw-key">key=${evt.key === null ? 'null' : escapeHtml(evt.key)}</span>
        <span class="raw-time">${ts}</span>
      </summary>
      <pre>${escapeHtml(prettyJson(evt.value))}</pre>
    `;
    log.prepend(line);
    while (log.children.length > 200) log.removeChild(log.lastChild);
  }

  function summarizeValue(v) {
    if (v === null || v === undefined) return '(empty payload)';
    if (typeof v !== 'object') return String(v);
    // Pick a few likely-interesting fields
    const fields = ['orderId', 'paymentId', 'notificationId', 'customerId',
                    'recipient', 'channel', 'amount', 'product', 'status',
                    'priority', 'method'];
    const parts = [];
    for (const f of fields) {
      if (v[f] !== undefined && v[f] !== null) {
        parts.push(`${f}=${v[f]}`);
        if (parts.length >= 4) break;
      }
    }
    return parts.length ? parts.join(' · ') : JSON.stringify(v).slice(0, 80);
  }

  function connectSse() {
    const sseDot = $('#sseDot');
    const sseState = $('#sseState');
    sseDot.className = 'dot';
    sseState.textContent = 'connecting…';

    const es = new EventSource('/api/live/events');
    es.addEventListener('open', () => {
      sseDot.classList.add('ok');
      sseState.textContent = 'connected';
    });
    es.addEventListener('error', () => {
      sseDot.classList.remove('ok');
      sseDot.classList.add('err');
      sseState.textContent = 'reconnecting…';
      // EventSource auto-reconnects, no manual action needed
    });
    es.addEventListener('hello', () => {
      sseDot.classList.add('ok');
      sseState.textContent = 'connected';
    });
    es.addEventListener('kafka', (e) => {
      try {
        const evt = JSON.parse(e.data);
        renderEvent(evt);
      } catch (err) {
        console.warn('Bad SSE payload', e.data, err);
      }
    });
  }
  connectSse();

  // ---------- Lane clearing ----------
  $$('.clear-topic').forEach((btn) => {
    btn.addEventListener('click', () => {
      const topic = btn.dataset.topic;
      $$(`.lanes[data-topic="${CSS.escape(topic)}"] .lane-body`).forEach((el) => (el.innerHTML = ''));
    });
  });
  $('#clearLog').addEventListener('click', () => {
    $('#rawLog').innerHTML = '<div class="raw-empty">Cleared. Waiting for the next event…</div>';
  });

  // ---------- Forms ----------
  function showOut(form, ok, message, data) {
    const out = form.querySelector('.form-out');
    out.className = 'form-out ' + (ok ? 'ok' : 'err');
    let body = `<strong>${escapeHtml(message)}</strong>`;
    if (data) {
      body += `<pre>${escapeHtml(prettyJson(data))}</pre>`;
    }
    out.innerHTML = body;
  }

  async function callJson(method, url, body) {
    const opts = { method, headers: { 'Accept': 'application/json' } };
    if (body !== undefined) {
      opts.headers['Content-Type'] = 'application/json';
      opts.body = JSON.stringify(body);
    }
    const res = await fetch(url, opts);
    let payload = null;
    try { payload = await res.json(); } catch (_) { /* no body */ }
    return { ok: res.ok, status: res.status, payload };
  }

  function formValues(form) {
    const obj = {};
    new FormData(form).forEach((v, k) => { obj[k] = v; });
    // Coerce numeric / boolean fields
    if (obj.quantity !== undefined) obj.quantity = Number(obj.quantity);
    if (obj.amount !== undefined) obj.amount = Number(obj.amount);
    if (obj.count !== undefined) obj.count = Number(obj.count);
    if (form.querySelector('[name="success"]')) {
      obj.success = !!form.querySelector('[name="success"]').checked;
    }
    return obj;
  }

  // Single order
  $('#orderForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const v = formValues(e.target);
    const { ok, status, payload } = await callJson('POST', '/api/orders', v);
    showOut(e.target, ok, ok ? `accepted (${status})` : `failed (${status})`, payload);
  });

  // Bulk transactional orders
  $('#bulkForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const v = formValues(e.target);
    const count = v.count; delete v.count;
    const url = `/api/orders/bulk?count=${encodeURIComponent(count)}`;
    const { ok, status, payload } = await callJson('POST', url, v);
    showOut(e.target, ok, ok ? `published ${count} in a transaction (${status})` : `failed (${status})`, payload);
  });

  // Cancel order
  $('#cancelForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const v = formValues(e.target);
    const url = `/api/orders/${encodeURIComponent(v.orderId)}/cancel?customerId=${encodeURIComponent(v.customerId)}`;
    const { ok, status, payload } = await callJson('POST', url);
    showOut(e.target, ok, ok ? `cancel sent (${status})` : `failed (${status})`, payload);
  });

  // Single payment
  $('#paymentForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const v = formValues(e.target);
    const { ok, status, payload } = await callJson('POST', '/api/payments', v);
    showOut(e.target, ok, ok ? `paid (${status})` : `failed (${status})`, payload);
  });

  // Load test
  $('#loadForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const v = formValues(e.target);
    const url = `/api/payments/load?count=${encodeURIComponent(v.count)}&orderId=${encodeURIComponent(v.orderId)}`;
    const { ok, status, payload } = await callJson('POST', url);
    showOut(e.target, ok, ok ? `flooded ${v.count} payments (${status})` : `failed (${status})`, payload);
  });

  // Notification
  $('#notifForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const v = formValues(e.target);
    const { ok, status, payload } = await callJson('POST', '/api/notifications', v);
    showOut(e.target, ok, ok ? `notification sent (${status})` : `failed (${status})`, payload);
  });
})();
