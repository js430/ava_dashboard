// Binder view for the card tracker: the same filtered, sorted cards as the
// list, laid out nine to a page. Two pages side by side on wide screens,
// one page on phones. Picking a card opens its detail panel like the list does.
(function () {
  var PER_PAGE = 9;
  var phone = window.matchMedia('(max-width: 860px)');

  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text != null) e.textContent = text;
    return e;
  }

  // opts: { root, gameLabel(key), onPick(id), sortName() }
  window.rmBinder = function (opts) {
    var root = opts.root;
    var spread = 0;          // index of the left-hand page
    var lastRows = [], lastSelected = null, lastEmpty = '';

    function pagesShown() { return phone.matches ? 1 : 2; }

    function pocket(r, selectedId) {
      var b = el('button', 'rm-pocket' + (r.id === selectedId ? ' on' : ''));
      b.type = 'button';
      b.setAttribute('aria-pressed', r.id === selectedId ? 'true' : 'false');
      var label = [r.name, r.set_name, r.card_number ? '#' + r.card_number : null].filter(Boolean).join(', ');
      b.setAttribute('aria-label', label);
      b.title = label;

      var art = el('span', 'rm-pocket-art rm-pocket-game-' + String(r.game || '').replace(/[^a-z0-9_-]/gi, ''));
      art.appendChild(el('span', 'rm-pocket-game', opts.gameLabel(r.game)));
      var sc = r.potential_score;
      art.appendChild(el('span', 'rm-pocket-score' + (sc == null ? '' : sc >= 65 ? ' hi' : sc >= 45 ? ' mid' : ' low'),
        sc == null ? 'No score yet' : 'Score ' + Number(sc).toFixed(0)));
      b.appendChild(art);

      b.appendChild(el('span', 'rm-pocket-name', r.name));
      var row = el('span', 'rm-pocket-row');
      row.appendChild(el('span', null, r.price_mid == null ? '—' : '$' + Number(r.price_mid).toFixed(2)));
      var m = r.momentum_7d;
      if (m != null) {
        row.appendChild(el('span', m > 0.005 ? 'up' : m < -0.005 ? 'down' : null,
          (m > 0 ? '+' : '') + Number(m).toFixed(1) + '%'));
      }
      b.appendChild(row);
      b.addEventListener('click', function () { opts.onPick(r.id); });
      return b;
    }

    function page(rows, start, second, selectedId) {
      var p = el('div', 'rm-binder-page' + (second ? ' second' : ''));
      for (var i = 0; i < PER_PAGE; i++) {
        var r = rows[start + i];
        if (r) p.appendChild(pocket(r, selectedId));
        else { var e = el('span', 'rm-pocket rm-pocket-empty'); e.setAttribute('aria-hidden', 'true'); p.appendChild(e); }
      }
      return p;
    }

    function render(rows, selectedId, emptyMsg) {
      lastRows = rows; lastSelected = selectedId; lastEmpty = emptyMsg;
      root.textContent = '';
      var shown = pagesShown();
      var totalPages = Math.max(1, Math.ceil(rows.length / PER_PAGE));
      // Keep the left page on a spread boundary and inside the binder.
      spread = Math.min(spread, totalPages - 1);
      spread = spread - (spread % shown);

      var nav = el('div', 'rm-binder-nav rm-step');
      var prev = el('button'); prev.type = 'button'; prev.setAttribute('aria-label', 'Previous pages');
      prev.appendChild(el('span', 'rm-tri-l'));
      var next = el('button'); next.type = 'button'; next.setAttribute('aria-label', 'Next pages');
      next.appendChild(el('span', 'rm-tri-r'));
      prev.disabled = spread <= 0;
      next.disabled = spread + shown >= totalPages;
      prev.addEventListener('click', function () { spread = Math.max(0, spread - shown); render(lastRows, lastSelected, emptyMsg); });
      next.addEventListener('click', function () { spread = spread + shown; render(lastRows, lastSelected, emptyMsg); });

      var mid = el('div');
      var last = Math.min(totalPages, spread + shown);
      mid.appendChild(el('div', 'rm-binder-title',
        last > spread + 1 ? 'Pages ' + (spread + 1) + ' – ' + last : 'Page ' + (spread + 1)));
      mid.appendChild(el('div', 'rm-binder-sub',
        rows.length + ' card' + (rows.length === 1 ? '' : 's') + ' · ' + totalPages + ' page' + (totalPages === 1 ? '' : 's')
        + (opts.sortName ? ' · ' + opts.sortName() : '')));
      mid.setAttribute('aria-live', 'polite');
      nav.appendChild(prev); nav.appendChild(mid); nav.appendChild(next);
      root.appendChild(nav);

      var binder = el('div', 'rm-binder');
      if (!rows.length) {
        var p = el('div', 'rm-binder-page');
        p.appendChild(el('div', 'rm-binder-empty', emptyMsg || 'No cards to show.'));
        p.style.gridTemplateColumns = '1fr';
        binder.appendChild(p);
      } else {
        binder.appendChild(page(rows, spread * PER_PAGE, false, selectedId));
        var rings = el('div', 'rm-binder-rings');
        rings.setAttribute('aria-hidden', 'true');
        for (var i = 0; i < 4; i++) rings.appendChild(el('i'));
        binder.appendChild(rings);
        binder.appendChild(page(rows, (spread + 1) * PER_PAGE, true, selectedId));
      }
      root.appendChild(binder);
    }

    phone.addEventListener('change', function () { if (!root.hidden) render(lastRows, lastSelected, lastEmpty); });
    return {
      render: render,
      reset: function () { spread = 0; },
    };
  };
})();
