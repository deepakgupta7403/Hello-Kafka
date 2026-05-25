/* =========================================================================
   Kafka Explained — interactive bits
   ========================================================================= */
(function () {
  'use strict';

  // ----- Year -----
  const yearEl = document.getElementById('year');
  if (yearEl) yearEl.textContent = new Date().getFullYear();

  // ----- Theme toggle (persists in localStorage) -----
  const root = document.documentElement;
  const stored = localStorage.getItem('ke-theme');
  if (stored === 'light') root.setAttribute('data-theme', 'light');

  const toggle = document.getElementById('themeToggle');
  if (toggle) {
    toggle.addEventListener('click', () => {
      const isLight = root.getAttribute('data-theme') === 'light';
      if (isLight) {
        root.removeAttribute('data-theme');
        localStorage.setItem('ke-theme', 'dark');
      } else {
        root.setAttribute('data-theme', 'light');
        localStorage.setItem('ke-theme', 'light');
      }
    });
  }

  // ----- Copy buttons on code blocks -----
  document.querySelectorAll('.copy-btn').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const pre = btn.closest('.code-block').querySelector('pre');
      if (!pre) return;
      try {
        await navigator.clipboard.writeText(pre.innerText);
        const original = btn.textContent;
        btn.textContent = 'Copied!';
        btn.classList.add('copied');
        setTimeout(() => {
          btn.textContent = original;
          btn.classList.remove('copied');
        }, 1500);
      } catch (e) {
        btn.textContent = 'Press Ctrl+C';
      }
    });
  });

  // ----- Docs sidebar scroll-spy -----
  const sidebarLinks = document.querySelectorAll('.docs-sidebar a');
  if (sidebarLinks.length) {
    const sections = Array.from(sidebarLinks)
      .map((a) => document.querySelector(a.getAttribute('href')))
      .filter(Boolean);

    const setActive = () => {
      const scrollY = window.scrollY + 120;
      let current = sections[0];
      for (const s of sections) {
        if (s.offsetTop <= scrollY) current = s;
      }
      sidebarLinks.forEach((a) => {
        a.classList.toggle('active', a.getAttribute('href') === '#' + current.id);
      });
    };
    setActive();
    window.addEventListener('scroll', setActive, { passive: true });
  }

  // ----- Playground: kafka-style partition simulation -----
  //
  // Uses a deterministic 32-bit FNV-1a hash on the message key, exactly as
  // the Kafka default partitioner does: partition = hash(key) % numPartitions.
  // Same key always lands on the same partition.
  function fnv1a(str) {
    let h = 0x811c9dc5;
    for (let i = 0; i < str.length; i++) {
      h ^= str.charCodeAt(i);
      h = (h * 0x01000193) >>> 0;
    }
    return h >>> 0;
  }

  const pgVis = document.getElementById('pgVis');
  const pgLog = document.getElementById('pgLog');
  const pgSend = document.getElementById('pgSend');
  const pgKey = document.getElementById('pgKey');
  const pgValue = document.getElementById('pgValue');
  const pgPartitions = document.getElementById('pgPartitions');

  const partitionOffsets = {};

  function renderPartitions(count) {
    pgVis.innerHTML = '';
    for (let i = 0; i < count; i++) {
      const p = document.createElement('div');
      p.className = 'pg-partition';
      p.dataset.partition = String(i);
      p.innerHTML = `<h4>Partition ${i}</h4>`;
      pgVis.appendChild(p);
    }
  }

  function publish() {
    const key = (pgKey.value || '').trim();
    const value = (pgValue.value || '').trim();
    const numParts = Math.max(1, Math.min(12, parseInt(pgPartitions.value, 10) || 1));

    // Re-render if partition count changed
    if (pgVis.children.length !== numParts) {
      renderPartitions(numParts);
      Object.keys(partitionOffsets).forEach((k) => delete partitionOffsets[k]);
    }

    let partition;
    if (key === '') {
      // No key → round-robin-ish: use a counter on the producer
      publish._rr = (publish._rr || 0) + 1;
      partition = publish._rr % numParts;
    } else {
      partition = fnv1a(key) % numParts;
    }

    const offset = (partitionOffsets[partition] || 0);
    partitionOffsets[partition] = offset + 1;

    // Add to the partition column
    const col = pgVis.querySelector(`[data-partition="${partition}"]`);
    if (col) {
      const rec = document.createElement('div');
      rec.className = 'pg-record highlight';
      rec.innerHTML = `<strong>#${offset}</strong> · ${key ? `key=${escapeHtml(key)}` : '<em>null key</em>'}<br>${escapeHtml(value).slice(0, 80)}`;
      col.appendChild(rec);
      col.scrollTop = col.scrollHeight;
      setTimeout(() => rec.classList.remove('highlight'), 800);
    }

    // Log
    if (pgLog.querySelector('.pg-log-empty')) pgLog.innerHTML = '';
    const line = document.createElement('div');
    line.className = 'pg-log-line';
    const ts = new Date().toLocaleTimeString();
    line.innerHTML = `[${ts}] sent <span class="key">${key ? escapeHtml(key) : 'null'}</span> → <span class="part">partition ${partition}</span> @ offset ${offset}`;
    pgLog.prepend(line);
  }

  function escapeHtml(str) {
    return String(str).replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
    })[c]);
  }

  if (pgSend) {
    renderPartitions(parseInt(pgPartitions.value, 10) || 4);
    pgSend.addEventListener('click', publish);
    pgPartitions.addEventListener('change', () => {
      renderPartitions(parseInt(pgPartitions.value, 10) || 1);
      Object.keys(partitionOffsets).forEach((k) => delete partitionOffsets[k]);
    });
    // Send a few demo events so the playground isn't empty on load
    ['user-7', 'user-7', 'order-42', 'order-42', 'session-xy', 'user-100'].forEach((k, i) => {
      setTimeout(() => {
        pgKey.value = k;
        pgValue.value = `{"event":"demo","seq":${i}}`;
        publish();
      }, 300 + i * 250);
    });
  }
})();
