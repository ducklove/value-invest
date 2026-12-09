// Portfolio delegated DOM event handlers.
// Split from static/js/portfolio.js to keep portfolio features maintainable.
// --- Delegated event handlers ---------------------------------------------
// All row-level actions used to live in inline `onclick="fn('${code}')"`,
// which interpolates user-controlled strings (stock codes/names) into a JS
// string context. escapeHtml is not safe there — `'` becomes `&#39;` which
// the HTML parser decodes back to `'` before the JS evaluates, allowing
// break-out. We replace those with CSS classes + data attributes and a
// single document-level delegated handler, which also removes the per-render
// listener churn and prevents accumulated `document.click` listeners from
// menu/picker code.
(function initPfDelegation() {
  const onReady = () => {
    const portfolioRowFromTarget = (target) => (
      target.closest ? target.closest('#pfBody tr[data-code]') : null
    );
    const isPassivePortfolioRowTarget = (target) => {
      if (!target.closest) return false;
      return !target.closest([
        'a',
        'button',
        'input',
        'select',
        'textarea',
        'label',
        '.js-pf-row-drag',
        '.js-pf-bench-picker',
        '.pf-benchmark-picker',
        '.pf-pref-menu',
        '.pf-target-edit-wrap',
        '.pf-stock-tag',
        '.pf-group-chip',
        '.js-pf-performance-tooltip',
      ].join(','));
    };
    document.addEventListener('pointerdown', (e) => {
      if (portfolioRowFromTarget(e.target)) {
        _pfMarkPointerInteraction();
      }
    }, true);
    document.addEventListener('pointerup', (e) => {
      if (portfolioRowFromTarget(e.target)) {
        _pfMarkPointerInteraction(300);
      }
    }, true);
    document.addEventListener('click', (e) => {
      const t = e.target;
      if (typeof pfClosePerformanceTooltip === 'function' && !t.closest('.js-pf-performance-tooltip')) pfClosePerformanceTooltip();
      if (typeof pfCloseSummaryContributors === 'function' && !t.closest('.js-pf-contributors, #pfContributorPopover')) {
        pfCloseSummaryContributors();
      }
      const codeFromTr = (el) => {
        const host = el.closest('[data-code]');
        return host ? host.dataset.code : null;
      };
      let el;
      if ((el = t.closest('.js-pf-contributors'))) {
        pfOpenSummaryContributors(el, true);
      } else if (t.closest('.js-pf-contributors-close')) {
        pfCloseSummaryContributors(true);
      } else if (t.closest('.js-pf-row-drag')) {
        e.preventDefault();
        return;
      } else if ((el = t.closest('.js-pf-memo-edit'))) {
        e.preventDefault();
        e.stopPropagation();
        const code = codeFromTr(el);
        if (code && typeof pfOpenMemoEditor === 'function') pfOpenMemoEditor(code, el);
      } else if ((el = t.closest('.js-pf-save'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        if (code) savePortfolioEdit(code, undefined, el.closest('tr[data-code]'));
      } else if (t.closest('.js-pf-cancel')) {
        e.preventDefault();
        cancelPortfolioEdit();
      } else if (t.closest('.js-pf-cashflow')) {
        e.preventDefault();
        pfOpenCashflow();
      } else if ((el = t.closest('.js-pf-distribution'))) {
        e.preventDefault();
        loadFeatureScripts('distributions').then(() => pfOpenDistribution()).catch(err => reportApiError(err, '분배금 출금'));
      } else if ((el = t.closest('.js-pf-order'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        loadFeatureScripts('order').then(() => pfOpenBrokerOrder(code)).catch(err => reportApiError(err, '주문 창'));
      } else if ((el = t.closest('.js-pf-trade'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        loadFeatureScripts('trades').then(() => pfOpenTrade(code)).catch(err => reportApiError(err, '매매 기록'));
      } else if ((el = t.closest('.js-pf-edit'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        if (code) startPortfolioEdit(code);
      } else if ((el = t.closest('.js-pf-delete'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        if (code) deletePortfolioItem(code);
      } else if ((el = t.closest('.js-pf-bench-set'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        if (code) pfSetBenchmark(code, el.dataset.bench || '');
      } else if ((el = t.closest('.js-pf-bench-picker'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        if (code && PfStore.edit.code === code) pfShowBenchmarkPicker(code, el);
      } else if ((el = t.closest('.js-pf-open-tag-summary'))) {
        e.preventDefault();
        e.stopPropagation();
        pfOpenTagSummary(el.dataset.tag || '');
      } else if ((el = t.closest('.js-pf-open-group-summary'))) {
        e.preventDefault();
        e.stopPropagation();
        pfOpenGroupSummary(el.dataset.group || '');
      } else if ((el = t.closest('.js-pf-performance-tooltip'))) {
        e.preventDefault();
        e.stopPropagation();
      } else if ((el = t.closest('.js-pf-open-insight'))) {
        e.preventDefault();
        const code = codeFromTr(el);
        if (code) pfGoAnalyze(code, e);
      } else if ((el = t.closest('.js-pf-analyze'))) {
        const code = codeFromTr(el);
        if (code) { e.preventDefault(); pfGoAnalyze(code, e); }
      } else if ((el = t.closest('.js-pf-gold-gap'))) {
        const asset = el.dataset.gapAsset || _goldGapInfoForCode(codeFromTr(el)).asset;
        if (asset) _openGoldGapDashboard(asset);
      } else if ((el = t.closest('.js-pf-insight-action'))) {
        e.preventDefault();
        const action = pfAssetInsightActions[Number(el.dataset.actionIdx)];
        if (action) action.run();
      } else if ((el = t.closest('.js-pf-tag-add'))) {
        e.preventDefault();
        const panel = el.closest('.pf-insight-tag-panel');
        const input = panel ? panel.querySelector('.pf-insight-tag-input') : null;
        const code = el.dataset.code || panel?.dataset.code || pfAssetInsightCode;
        pfAddAssetTag(code, input ? input.value : '').catch(err => showToast(err.message));
      } else if ((el = t.closest('.js-pf-tag-remove'))) {
        e.preventDefault();
        pfRemoveAssetTag(el.dataset.code || pfAssetInsightCode, el.dataset.tag || '').catch(err => showToast(err.message));
      } else if ((el = t.closest('.js-pf-tag-suggest'))) {
        e.preventDefault();
        pfAddAssetTag(el.dataset.code || pfAssetInsightCode, el.dataset.tag || '').catch(err => showToast(err.message));
      } else if ((el = t.closest('.js-pf-cf-delete'))) {
        const id = Number(el.dataset.cfId);
        if (!isNaN(id)) deleteCashflow(id);
      } else if ((el = t.closest('.js-pf-nav-zoom'))) {
        const days = Number(el.dataset.zoomDays);
        if (!isNaN(days)) _navZoomToDays(days);
      } else if ((el = t.closest('.js-pf-value-zoom'))) {
        const days = Number(el.dataset.zoomDays);
        if (!isNaN(days)) _valueZoomToDays(days);
      } else if (t.closest('.js-pf-heat-toggle')) {
        e.preventDefault();
        pfToggleHeatMode();
      } else if ((el = t.closest('.js-pf-target-clear'))) {
        const code = codeFromTr(el);
        if (code) {
          e.preventDefault();
          e.stopPropagation();
          clearPortfolioTargetPrice(code);
        }
      } else if (!PfStore.edit.code && (el = portfolioRowFromTarget(t)) && isPassivePortfolioRowTarget(t)) {
        e.preventDefault();
        const code = codeFromTr(el);
        if (code) pfGoAnalyze(code, e);
      }
    });
    document.addEventListener('change', (e) => {
      const t = e.target;
      let el;
      if ((el = t.closest('.js-pf-group'))) {
        const host = el.closest('[data-code]');
        if (host) pfChangeGroup(host.dataset.code, el.value);
      } else if ((el = t.closest('.js-pf-pair'))) {
        const host = el.closest('[data-code]');
        if (host) pfChangePair(host.dataset.code, el.value || null);
      } else if ((el = t.closest('.js-pf-col-toggle'))) {
        pfToggleCol(el.dataset.colKey, el.checked);
      } else if ((el = t.closest('.js-pf-compact-toggle'))) {
        pfToggleCompactRows(el.checked);
      }
    });
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && typeof pfClosePerformanceTooltip === 'function') pfClosePerformanceTooltip();
      if (e.key === 'Escape' && typeof pfCloseSummaryContributors === 'function') {
        pfCloseSummaryContributors(Boolean(e.target.closest?.('#pfContributorPopover')));
      }
      const el = e.target.closest && e.target.closest('.pf-insight-tag-input');
      if (!el || e.key !== 'Enter') return;
      e.preventDefault();
      const panel = el.closest('.pf-insight-tag-panel');
      const code = panel?.dataset.code || pfAssetInsightCode;
      pfAddAssetTag(code, el.value).catch(err => showToast(err.message));
    });
    for (const type of ['pointerover', 'pointerout', 'focusin', 'focusout']) {
      document.addEventListener(type, event => {
        if (typeof pfPreviewPerformanceTooltip === 'function') pfPreviewPerformanceTooltip(event, type === 'pointerover' || type === 'focusin');
        if (typeof pfSummaryContributorPreview === 'function') {
          pfSummaryContributorPreview(event, type === 'pointerover' || type === 'focusin');
        }
      });
    }
  };
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', onReady);
  } else {
    onReady();
  }
})();

window.__VALUE_INVEST_PORTFOLIO_SPLIT_LOADED__ = true;
