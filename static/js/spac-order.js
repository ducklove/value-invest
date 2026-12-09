// The public dashboard can request that a ticket opens for a code. All account
// data, price/quantity entry, review and submission stay inside this origin.
(() => {
  const dashboardOrigin = 'https://ducklove.github.io';
  const embedded = window.parent !== window;
  const params = new URLSearchParams(location.search);
  const validCode = code => typeof code === 'string' && /^[0-9][0-9A-Z]{5}$/.test(code);
  const initialCode = params.get('code');
  const info = document.getElementById('spacOrderInfo');
  const status = document.getElementById('spacOrderStatus');
  const login = document.getElementById('spacOrderLogin');
  const retry = document.getElementById('spacOrderRetry');
  const dialog = document.getElementById('pfOrderDialog');
  const theme = params.get('theme') === 'dark' ? 'dark' : 'light';
  document.documentElement.dataset.theme = theme;
  document.documentElement.toggleAttribute('data-inline', embedded);
  if (!validCode(initialCode)) {
    status.textContent = '스팩 헌터에서 주문할 종목을 선택해 주세요.';
    return;
  }

  // A browser that blocks third-party session cookies returns here as a
  // first-party page after login. Keep the actual SPAC dashboard behind the
  // ticket. Further selections need neither another login nor a navigation.
  let dashboard;
  let opening = false;
  if (!embedded) {
    dashboard = document.createElement('iframe');
    dashboard.className = 'spac-dashboard';
    dashboard.title = '스팩 헌터';
    dashboard.src = '/go/spac-hunter?' + new URLSearchParams({ code: initialCode, theme });
    dashboard.addEventListener('load', () => {
      dashboard.contentWindow.postMessage({ type: 'spac:order-host' }, dashboardOrigin);
    });
    document.body.prepend(dashboard);
    window.addEventListener('message', event => {
      if (event.source !== dashboard.contentWindow || event.origin !== dashboardOrigin ||
          event.data?.type !== 'spac:open-order' || !validCode(event.data.code) || dialog.open || opening) return;
      const url = new URL(location.href);
      url.searchParams.set('code', event.data.code);
      history.replaceState(null, '', url);
      openTicket(event.data.code);
    });
  } else {
    dialog.addEventListener('close', () => {
      window.parent.postMessage({ type: 'spac:close-order' }, dashboardOrigin);
    });
  }

  async function openTicket(code) {
    opening = true;
    info.hidden = false;
    login.hidden = retry.hidden = true;
    try {
      const session = await apiFetchJson('/api/auth/me');
      if (!session.authenticated) {
        status.textContent = 'NH 연동 계좌를 확인하려면 로그인이 필요합니다. 로그인 후 스팩 헌터에서 주문을 계속합니다.';
        const target = '/spac-order?' + new URLSearchParams({ code, theme });
        login.href = '/login?' + new URLSearchParams({ return_to: target });
        login.hidden = false;
        return;
      }
      info.hidden = true;
      QuoteManager.connect();
      await pfOpenBrokerOrder(code);
    } catch {
      info.hidden = false;
      status.textContent = '주문 화면을 불러오지 못했습니다.';
      retry.hidden = false;
      retry.onclick = () => openTicket(code);
    } finally {
      opening = false;
    }
  }

  dialog.addEventListener('close', () => QuoteManager.disconnect());
  window.addEventListener('pagehide', () => QuoteManager.disconnect());
  window.addEventListener('pageshow', event => {
    if (event.persisted && dialog.open) QuoteManager.connect();
  });
  openTicket(initialCode);
})();
