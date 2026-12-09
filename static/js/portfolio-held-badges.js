// Shared by linked dashboards. Only explicit stock labels opt in; no names are
// guessed. A hub link hands off a snapshot in the fragment, which is consumed
// immediately; direct visits can still use the credentialed API when available.
(() => {
  const endpoint = new URL('/api/portfolio/held-codes', document.currentScript.src).href;
  const showQuantity = document.currentScript.hasAttribute('data-show-quantity');
  const selector = '[data-portfolio-code]';
  let codes = new Set();
  let quantities = new Map();
  let pending;
  const normalize = value => String(value || '').trim().toUpperCase().replace(/\.(KS|KQ|US)$/, '');
  function addQuantity(code, value) {
    if (Number.isFinite(value) && value > 0) quantities.set(code, (quantities.get(code) || 0) + value);
  }
  // Consume only the `vc-held=` segment of the fragment. Every other segment
  // (e.g. `#gold-history`, `#section=a&b`) is kept byte-for-byte; re-serialising
  // through URLSearchParams would turn `#gold-history` into `#gold-history=`.
  // Script version tag: 20260930-vc (config/ecosystem.json heldBadges.version).
  const isHeldSegment = segment => segment === 'vc-held' || segment.startsWith('vc-held=');
  const segments = location.hash.slice(1).split('&');
  const heldSegment = segments.find(isHeldSegment);
  const hasSnapshot = heldSegment !== undefined;
  if (hasSnapshot) {
    let heldValue = heldSegment.slice('vc-held='.length).replace(/\+/g, ' ');
    try { heldValue = decodeURIComponent(heldValue); } catch (_) { heldValue = ''; }
    for (const entry of heldValue.split(',')) {
      const [rawCode, quantity] = entry.split(':');
      if (!/^[A-Z0-9][A-Z0-9.-]{0,29}$/.test(rawCode)) continue;
      const code = normalize(rawCode);
      // Older links contain codes only. Keep their badges without inventing quantities.
      codes.add(code);
      const value = Number(quantity);
      addQuantity(code, value);
    }
    const rest = segments.filter(segment => !isHeldSegment(segment)).join('&');
    history.replaceState(history.state, '', location.pathname + location.search + (rest ? '#' + rest : ''));
  }
  const style = document.createElement('style');
  style.textContent = `
    .portfolio-held-badge {
      display:inline-block; margin-inline-start:5px; padding:1px 5px;
      border:1px solid #86bfa3; border-radius:4px; background:#e5f5eb;
      color:#17613b; font-size:11px; font-weight:700; line-height:1.5;
      vertical-align:middle; white-space:nowrap; cursor:help;
    }
    [data-theme="dark"] .portfolio-held-badge {
      background:#163b2b; color:#a2ebbd; border-color:#397855;
    }`;
  document.head.appendChild(style);

  function matchedCodes(label) {
    return [...new Set([label.dataset.portfolioCode, ...(label.dataset.portfolioAliases || '').split(',')]
      .map(normalize).filter(code => codes.has(code)))];
  }

  function renderBadge(badge, label, matches) {
    const quantity = matches.every(code => quantities.has(code))
      ? matches.reduce((sum, code) => sum + quantities.get(code), 0) : undefined;
    const price = Number(label.dataset.portfolioPrice);
    const value = quantity * price;
    const currency = label.dataset.portfolioCurrency || 'KRW';
    const currencyValid = /^[A-Z]{3}$/.test(currency);
    const digits = ['KRW', 'JPY', 'VND'].includes(currency) ? 0 : 2;
    const quantityText = quantity == null ? '확인 불가' : `${quantity.toLocaleString('ko-KR', { maximumFractionDigits: 20 })}주`;
    const valueText = quantity != null && currencyValid && Number.isFinite(price) && price > 0 && Number.isFinite(value)
      ? `${value.toLocaleString('ko-KR', { maximumFractionDigits: digits })}${currency === 'KRW' ? '원' : ' ' + currency}` : '확인 불가';
    const caption = showQuantity && quantity != null ? `보유 ${quantityText}` : '보유';
    if (badge.textContent !== caption) badge.textContent = caption;
    badge.title = `보유수량: ${quantityText}\n평가액: ${valueText}\n화면 현재가 기준${hasSnapshot ? ' · 수량은 링크를 연 시점 기준' : ''}`;
    badge.setAttribute('aria-label', `보유 · ${badge.title}`);
  }

  const observer = new MutationObserver(render);
  function render() {
    observer.disconnect();
    document.querySelectorAll(selector).forEach(label => {
      let badge = Array.from(label.children).find(child => child.classList.contains('portfolio-held-badge'));
      const matches = matchedCodes(label);
      if (!matches.length) {
        badge?.remove();
      } else {
        if (!badge) {
          badge = document.createElement('span');
          badge.className = 'portfolio-held-badge';
          label.appendChild(badge);
        }
        renderBadge(badge, label, matches);
      }
    });
    observer.observe(document.body, {
      childList: true, subtree: true, attributes: true,
      attributeFilter: ['data-portfolio-code', 'data-portfolio-price', 'data-portfolio-currency', 'data-portfolio-aliases'],
    });
  }

  async function refresh() {
    if (hasSnapshot) { render(); return; }
    pending?.abort();
    const controller = new AbortController();
    pending = controller;
    codes = new Set();
    quantities = new Map();
    render();
    const timeout = setTimeout(() => controller.abort(), 8000);
    try {
      const response = await fetch(endpoint, {
        credentials: 'include', cache: 'no-store', signal: controller.signal,
      });
      if (!response.ok) return;
      const data = await response.json();
      if (controller !== pending || controller.signal.aborted) return;
      codes = new Set((Array.isArray(data.codes) ? data.codes : [])
        .filter(code => typeof code === 'string' && code.trim()).map(normalize));
      quantities = new Map();
      for (const [code, value] of Object.entries(data.quantities || {})) addQuantity(normalize(code), value);
      render();
    } catch (_) {
      // Optional personalization: unavailable sessions/network leave the dashboard usable.
    } finally {
      clearTimeout(timeout);
    }
  }
  window.addEventListener('focus', refresh);
  window.addEventListener('pagehide', () => {
    pending?.abort();
    observer.disconnect();
  });
  window.addEventListener('pageshow', event => { if (event.persisted) refresh(); });
  document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
  refresh();
})();
