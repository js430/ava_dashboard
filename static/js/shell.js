// Region Map shell: time-of-day looks, the phone "More" sheet, the inline
// Yes / No prompt and the area sign. Pages that redraw something when the
// look changes listen for the `themechange` event on document.
(function () {
  var root = document.documentElement;
  var LOOKS = ['morning', 'light', 'dark'];
  var NAMES = { morning: 'Morning', light: 'Day', dark: 'Night' };

  function store(k, v) { try { if (v === null) localStorage.removeItem(k); else localStorage.setItem(k, v); } catch (e) {} }
  function read(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }

  // Same hours as the pre-paint script in each page's <head>.
  function clockLook() {
    var h = new Date().getHours();
    return h >= 5 && h < 10 ? 'morning' : (h >= 10 && h < 18 ? 'light' : 'dark');
  }
  function isAuto() { return read('themeAuto') === '1'; }
  function current() { return root.getAttribute('data-theme') || 'light'; }

  function syncControls() {
    var t = current(), auto = isAuto();
    document.querySelectorAll('[data-look]').forEach(function (b) {
      b.setAttribute('aria-pressed', b.getAttribute('data-look') === t ? 'true' : 'false');
    });
    document.querySelectorAll('.rm-tod').forEach(function (g) { g.classList.toggle('auto', auto); });
    document.querySelectorAll('[data-look-auto]').forEach(function (c) { c.checked = auto; });
    document.querySelectorAll('.rm-theme').forEach(function (b) {
      b.setAttribute('aria-label', t === 'dark' ? 'Switch to day look' : 'Switch to night look');
    });
  }

  function apply(t) {
    if (LOOKS.indexOf(t) < 0) t = 'light';
    var changed = current() !== t;
    root.setAttribute('data-theme', t);
    syncControls();
    if (changed) document.dispatchEvent(new CustomEvent('themechange', { detail: { theme: t } }));
  }

  // Pick a look by hand: this also stops following the clock.
  window.rmSetTheme = function (t) {
    store('themeAuto', null);
    store('theme', t);
    apply(t);
  };
  window.rmSetAuto = function (on) {
    store('themeAuto', on ? '1' : null);
    if (on) apply(clockLook()); else { store('theme', current()); syncControls(); }
  };
  // Older one-button pages (sign-in, terms): flip between Day and Night.
  window.toggleTheme = function () { window.rmSetTheme(current() === 'dark' ? 'light' : 'dark'); };
  window.rmLookName = function (t) { return NAMES[t || current()] || 'Day'; };

  // Theme colour read from the CSS variables, for pages that draw on a canvas.
  window.rmColor = function (name) {
    return getComputedStyle(root).getPropertyValue('--' + name).trim();
  };

  // Inline Yes / No prompt next to the element that asked.
  // Resolves true for Yes; No, Escape or a click elsewhere resolve false.
  window.rmConfirm = function (message, anchor) {
    if (!anchor) {
      // Inline onclick handlers don't pass the button along, so use the
      // element that was clicked if there is one, then whatever has focus.
      var ev = window.event, t = ev && ev.target;
      anchor = (t && t.closest && t.closest('button, a, [role="button"]')) || document.activeElement;
    }
    if (anchor === document.body || anchor === document.documentElement) anchor = null;
    return new Promise(function (resolve) {
      var old = document.querySelector('.rm-ask');
      if (old) old.remove();

      var box = document.createElement('div');
      box.className = 'rm-ask';
      box.setAttribute('role', 'alertdialog');
      var msgId = 'rmAskMsg' + Date.now();
      box.setAttribute('aria-labelledby', msgId);
      var msg = document.createElement('div');
      msg.className = 'rm-ask-msg rm-frame';
      msg.id = msgId;
      msg.textContent = message;
      var pick = document.createElement('div');
      pick.className = 'rm-ask-pick rm-frame';
      var yes = document.createElement('button');
      yes.type = 'button'; yes.textContent = 'Yes';
      var no = document.createElement('button');
      no.type = 'button'; no.textContent = 'No';
      pick.appendChild(yes); pick.appendChild(no);
      box.appendChild(msg); box.appendChild(pick);
      document.body.appendChild(box);

      // Place under the anchor, right edges lined up; above it if there's no room below.
      var r = anchor && anchor.getBoundingClientRect ? anchor.getBoundingClientRect() : null;
      var bw = box.offsetWidth, bh = box.offsetHeight;
      var vw = document.documentElement.clientWidth, vh = window.innerHeight;
      var left, top;
      // An anchor that's hidden or scrolled out of view gets the prompt centred instead.
      if (r && (r.width || r.height) && r.bottom > 0 && r.top < vh) {
        left = Math.min(Math.max(12, r.right - bw), vw - bw - 12);
        top = r.bottom + 8;
        if (top + bh > vh - 12 && r.top - bh - 8 > 12) top = r.top - bh - 8;
      } else {
        left = Math.max(12, (vw - bw) / 2);
        top = Math.max(12, (vh - bh) / 3);
      }
      box.style.left = (left + window.scrollX) + 'px';
      box.style.top = (top + window.scrollY) + 'px';

      function done(v) {
        document.removeEventListener('keydown', onKey, true);
        document.removeEventListener('mousedown', onOutside, true);
        box.remove();
        if (anchor && anchor.focus && document.contains(anchor)) { try { anchor.focus({ preventScroll: true }); } catch (e) {} }
        resolve(v);
      }
      function onKey(ev) {
        if (ev.key === 'Escape') { ev.preventDefault(); done(false); }
        else if (ev.key === 'ArrowUp' || ev.key === 'ArrowDown') {
          ev.preventDefault();
          (document.activeElement === yes ? no : yes).focus();
        } else if (ev.key === 'Tab') {
          ev.preventDefault();
          (document.activeElement === yes ? no : yes).focus();
        }
      }
      function onOutside(ev) { if (!box.contains(ev.target)) done(false); }
      yes.addEventListener('click', function () { done(true); });
      no.addEventListener('click', function () { done(false); });
      document.addEventListener('keydown', onKey, true);
      setTimeout(function () { document.addEventListener('mousedown', onOutside, true); }, 0);
      // The safe answer starts selected.
      no.focus({ preventScroll: true });
    });
  };

  // Area sign: drops in under the top bar for a couple of seconds.
  var signTimer = null;
  window.rmAreaSign = function (name, sub, colour) {
    var sign = document.getElementById('rmSign');
    if (!sign) {
      sign = document.createElement('div');
      sign.id = 'rmSign';
      sign.className = 'rm-sign';
      sign.setAttribute('role', 'status');
      var band = document.createElement('div'); band.className = 'rm-sign-band';
      var body = document.createElement('div'); body.className = 'rm-sign-body';
      var text = document.createElement('div');
      var n = document.createElement('div'); n.className = 'rm-sign-name';
      var s = document.createElement('div'); s.className = 'rm-sign-sub';
      text.appendChild(n); text.appendChild(s);
      body.appendChild(document.createElement('i'));
      body.appendChild(text);
      body.appendChild(document.createElement('i'));
      sign.appendChild(band); sign.appendChild(body);
      document.body.appendChild(sign);
    }
    sign.querySelector('.rm-sign-name').textContent = name;
    sign.querySelector('.rm-sign-sub').textContent = sub || '';
    sign.querySelector('.rm-sign-band').style.background = colour || '';
    sign.classList.remove('show');
    void sign.offsetWidth;
    sign.classList.add('show');
    clearTimeout(signTimer);
    signTimer = setTimeout(function () { sign.classList.remove('show'); }, 2200);
  };

  // Game switcher for phones: ◀ name ▶ in place of a row of game buttons.
  // The row is marked data-rm-switch="Game" plus class rm-switch-hide (hidden
  // on phones by CSS). The arrows just click the row's own buttons, so the
  // page's existing handlers do the real work; the switcher follows whichever
  // button is on (class on/active or aria-pressed), including rows redrawn later.
  function buildSwitch(group) {
    var what = group.getAttribute('data-rm-switch') || 'Game';
    var box = document.createElement('div');
    box.className = 'rm-switch rm-frame';
    box.setAttribute('role', 'group');
    box.setAttribute('aria-label', what);
    function arrow(dir) {
      var b = document.createElement('button');
      b.type = 'button';
      b.className = 'rm-btn-quiet';
      b.setAttribute('aria-label', (dir < 0 ? 'Previous ' : 'Next ') + what.toLowerCase());
      var tri = document.createElement('span');
      tri.className = dir < 0 ? 'rm-tri-l' : 'rm-tri-r';
      b.appendChild(tri);
      b.addEventListener('click', function () { step(dir); });
      return b;
    }
    var mid = document.createElement('div');
    var name = document.createElement('div');
    name.className = 'rm-switch-name';
    name.setAttribute('aria-live', 'polite');
    var dots = document.createElement('div');
    dots.className = 'rm-switch-dots';
    dots.setAttribute('aria-hidden', 'true');
    mid.appendChild(name); mid.appendChild(dots);
    box.appendChild(arrow(-1)); box.appendChild(mid); box.appendChild(arrow(1));
    group.parentNode.insertBefore(box, group);

    function buttons() { return Array.prototype.slice.call(group.querySelectorAll('button')); }
    function onIndex(list) {
      for (var i = 0; i < list.length; i++) {
        var b = list[i];
        if (b.classList.contains('on') || b.classList.contains('active') || b.getAttribute('aria-pressed') === 'true') return i;
      }
      return 0;
    }
    function sync() {
      var list = buttons();
      box.style.visibility = list.length > 1 ? '' : 'hidden';
      var at = onIndex(list);
      name.textContent = list[at] ? list[at].textContent.trim() : '';
      dots.textContent = '';
      list.forEach(function (b, i) { var d = document.createElement('i'); if (i === at) d.className = 'on'; dots.appendChild(d); });
    }
    function step(dir) {
      var list = buttons();
      if (list.length < 2) return;
      var next = list[(onIndex(list) + dir + list.length) % list.length];
      next.click();
      sync();
    }
    sync();
    new MutationObserver(sync).observe(group, { childList: true, subtree: true, attributes: true, attributeFilter: ['class', 'aria-pressed'] });
  }

  document.addEventListener('DOMContentLoaded', function () {
    syncControls();
    document.querySelectorAll('[data-rm-switch]').forEach(buildSwitch);
    // Following the clock: check again every minute so the look changes on its own.
    setInterval(function () { if (isAuto()) apply(clockLook()); }, 60000);

    var sheet = document.getElementById('rmSheet');
    var more = document.getElementById('rmMore');
    if (!sheet || !more) return;
    function close() {
      sheet.classList.remove('open');
      more.setAttribute('aria-expanded', 'false');
    }
    more.addEventListener('click', function () {
      var open = !sheet.classList.contains('open');
      sheet.classList.toggle('open', open);
      more.setAttribute('aria-expanded', open ? 'true' : 'false');
      if (open) { var first = sheet.querySelector('a.on, a, button'); if (first) first.focus(); }
    });
    sheet.addEventListener('click', function (ev) { if (ev.target === sheet) close(); });
    document.addEventListener('keydown', function (ev) { if (ev.key === 'Escape') close(); });
  });
})();
