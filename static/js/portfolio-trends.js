// Portfolio NAV/value trend charts and return cards.
// Split from static/js/portfolio.js to keep portfolio features maintainable.
let _navChartInstance = null;
// 탭 전환 등으로 container 크기가 늦게 확정될 때 ECharts 가 0 크기로
// init 되어 차트가 아예 안 보이는 증상 대응. treemap 과 동일 패턴.
let _navChartResizeObserver = null;
let _valueChartResizeObserver = null;
let _navChartRenderSeq = 0;
let _valueChartRenderSeq = 0;
let _navChartData = [];  // cached for benchmark overlay
let _navChartSeriesForAxis = [];
let _navBenchSeriesForAxis = [];
let _valueChartData = [];
let _valueChartSeriesForAxis = [];

async function _waitForChartContainer(container) {
  for (let i = 0; i < 5; i++) {
    await new Promise(r => requestAnimationFrame(r));
    const rect = container.getBoundingClientRect();
    if (rect.width > 20 && rect.height > 20) return true;
  }
  return false;
}

function _kickChartResize(chart) {
  if (!chart || typeof chart.resize !== 'function') return;
  requestAnimationFrame(() => chart.resize());
  setTimeout(() => chart.resize(), 120);
}

function _isMobileChartMode() {
  return (typeof window !== 'undefined' && window.matchMedia?.('(max-width: 900px)')?.matches)
    || (typeof USE_UPLOT !== 'undefined' && USE_UPLOT);
}

function _chartZoomWindow(length, startPct = 0, endPct = 100) {
  const last = Math.max(0, length - 1);
  return {
    startIdx: Math.max(0, Math.min(last, Math.round(startPct / 100 * last))),
    endIdx: Math.max(0, Math.min(last, Math.round(endPct / 100 * last))),
  };
}

function _chartWindowFromInstance(chart, length) {
  try {
    const dz = chart?.getOption?.()?.dataZoom?.[0];
    return _chartZoomWindow(length, dz?.start ?? 0, dz?.end ?? 100);
  } catch (_) {
    return _chartZoomWindow(length, 0, 100);
  }
}

function _chartDataToNumbers(values) {
  return (values || []).map(v => {
    if (v === null || v === undefined || v === '' || v === '-') return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  });
}

const _PF_DAY_MS = 86400000;

function _pfDateMs(rowOrDate) {
  const raw = typeof rowOrDate === 'string' ? rowOrDate : rowOrDate?.date;
  const text = String(raw || '');
  const match = /^(\d{4})-(\d{2})-(\d{2})/.exec(text);
  if (match) return Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  const fallback = Date.parse(text);
  return Number.isFinite(fallback) ? fallback : NaN;
}

function _findLookbackIndexByDays(data, days, endIdx = (data?.length || 0) - 1) {
  if (!Array.isArray(data) || endIdx <= 0 || !(days > 0)) return -1;
  const endMs = _pfDateMs(data[endIdx]);
  if (!Number.isFinite(endMs)) return -1;
  const targetMs = endMs - days * _PF_DAY_MS;
  for (let i = endIdx - 1; i >= 0; i--) {
    const ms = _pfDateMs(data[i]);
    if (Number.isFinite(ms) && ms <= targetMs) return i;
  }
  return -1;
}

function _periodPctByCalendarDays(data, values, days, endIdx = (data?.length || 0) - 1) {
  const startIdx = _findLookbackIndexByDays(data, days, endIdx);
  const latest = values?.[endIdx];
  const base = startIdx >= 0 ? values[startIdx] : null;
  if (!Number.isFinite(Number(latest)) || !Number.isFinite(Number(base)) || !(Number(base) > 0)) return null;
  return ((Number(latest) / Number(base)) - 1) * 100;
}

function _valuesWithinCalendarDays(data, values, days, endIdx = (data?.length || 0) - 1) {
  if (!Array.isArray(data) || !Array.isArray(values) || endIdx < 0) return [];
  const endMs = _pfDateMs(data[endIdx]);
  if (!Number.isFinite(endMs)) return values.slice(Math.max(0, endIdx - days), endIdx + 1).filter(v => Number.isFinite(Number(v)));
  const startMs = endMs - days * _PF_DAY_MS;
  const result = [];
  for (let i = 0; i <= endIdx; i++) {
    const ms = _pfDateMs(data[i]);
    const value = Number(values[i]);
    if (Number.isFinite(ms) && ms >= startMs && ms <= endMs && Number.isFinite(value)) result.push(value);
  }
  if (result.length) return result;
  return values.slice(Math.max(0, endIdx - days), endIdx + 1).filter(v => Number.isFinite(Number(v)));
}

function _visibleChartValues(seriesList, startIdx, endIdx) {
  const values = [];
  for (const series of seriesList || []) {
    for (let i = startIdx; i <= endIdx; i++) {
      const raw = series?.[i];
      if (raw === null || raw === undefined || raw === '' || raw === '-') continue;
      const n = Number(raw);
      if (Number.isFinite(n)) values.push(n);
    }
  }
  return values;
}

function _axisRangeForVisibleSeries(seriesList, startIdx, endIdx, yZero) {
  const values = _visibleChartValues(seriesList, startIdx, endIdx);
  if (!values.length) {
    return { min: yZero ? 0 : 'dataMin', max: undefined };
  }
  const dataMin = Math.min(...values);
  let min = dataMin;
  let max = Math.max(...values);
  if (yZero) min = 0;
  if (min === max) {
    const pad = Math.max(Math.abs(max) * 0.02, 1);
    if (!yZero) min -= pad;
    max += pad;
  } else {
    const pad = (max - min) * 0.06;
    if (!yZero) min -= pad;
    max += pad;
  }
  if (!yZero && dataMin >= 0 && min < 0) min = 0;
  return { min, max };
}

function _applyVisibleYAxis(chart, seriesList, startIdx, endIdx, yZero) {
  if (!chart?.setOption) return;
  const axisRange = _axisRangeForVisibleSeries(seriesList, startIdx, endIdx, yZero);
  chart.setOption({ yAxis: axisRange });
  return axisRange;
}

function _updateChartRangeLabel(elId, data, startIdx, endIdx) {
  const el = document.getElementById(elId);
  if (!el) return;
  if (!data?.length || !data[startIdx] || !data[endIdx]) {
    el.innerHTML = '';
    return;
  }
  const start = data[startIdx].date;
  const end = data[endIdx].date;
  const days = Math.max(0, Math.round((new Date(end) - new Date(start)) / 86400000)) + 1;
  const points = Math.max(0, endIdx - startIdx + 1);
  el.innerHTML = `표시 기간 <strong>${escapeHtml(start)} ~ ${escapeHtml(end)}</strong><span>${days.toLocaleString()}일 · ${points.toLocaleString()}개 스냅샷</span>`;
}

// Keep neighboring axis labels distinct even for small moves in 원 or 억.
function _pfAxisDigits(step, minimum = 0) {
  if (!(step > 0)) return minimum;
  return Math.max(minimum, Math.min(8, Math.ceil(-Math.log10(step))));
}

function _pfMobileStats(items) {
  // The two charts use the same 3-column order. Avoid labelling the simple
  // annualized change a compound return. The mobile chart has no data zoom.
  const annual = items.find(p => p.role === 'cagr');
  const year = items.find(p => p.role === 'year');
  return [items[0], {...year, label:'전년 대비'}, {...annual, label:'연 환산'},
    ...items.filter(p => p.days && p.days <= 90), ...items.filter(p => p.role === 'range')];
}

async function renderNavChart(data) {
  const container = document.getElementById('pfNavChart');
  if (!container) return;
  const renderSeq = ++_navChartRenderSeq;
  if (_navChartInstance) { _navChartInstance.dispose(); _navChartInstance = null; }
  if (_navChartResizeObserver) { _navChartResizeObserver.disconnect(); _navChartResizeObserver = null; }
  _navChartData = data || [];
  data = _navChartData;

  if (!data.length) {
    container.innerHTML = '<div class="pf-chart-message">스냅샷 데이터가 없습니다.</div>';
    _updateChartRangeLabel('pfNavRange', [], 0, 0);
    return;
  }
  if (typeof PortfolioTrendChart === 'undefined') {
    container.innerHTML = '<div class="pf-chart-message">차트 렌더러를 불러오지 못했습니다.</div>';
    return;
  }

  const navValues = data.map(d => {
    const value = d.return_nav ?? d.nav;
    if (PfStore.currency.unit === 'USD' && d.fx_usdkrw && d.fx_usdkrw > 0) return value / d.fx_usdkrw;
    return value;
  });
  const labels = data.map(d => d.date);

  const last365 = data.slice(-365);
  const yoyPct = last365.length > 1
    ? ((navValues[navValues.length - 1] / navValues[navValues.length - last365.length]) - 1) * 100 : 0;
  const navColor = returnToColor(yoyPct);
  const mobileChartMode = _isMobileChartMode();

  // Precompute benchmark ratio maps (close / first_close for each date)
  const benchCodes = mobileChartMode ? [] : _getSelectedBenchmarks();
  _benchRatios = {};
  for (const code of benchCodes) {
    const raw = _benchCache[code] || [];
    if (!raw.length) continue;
    const firstClose = raw[0].close;
    if (!firstClose) continue;
    const ratioByLabel = {};
    raw.forEach(d => { ratioByLabel[d.date] = d.close / firstClose; });
    _benchRatios[code] = ratioByLabel;
  }

  // Build benchmark series scaled to the NAV value at the first visible
  // overlapping date. That gives the benchmark line the same left anchor as
  // NAV even when the benchmark feed starts a few dates after the portfolio.
  function buildBenchSeries(startIdx) {
    const series = [];
    for (const code of benchCodes) {
      const ratioMap = _benchRatios[code];
      if (!ratioMap) continue;
      // Find the ratio at the start index (first overlapping date from startIdx onward)
      let baseRatio = null;
      let anchorIdx = null;
      for (let i = startIdx; i < labels.length; i++) {
        if (ratioMap[labels[i]] != null && Number.isFinite(Number(navValues[i]))) {
          baseRatio = ratioMap[labels[i]];
          anchorIdx = i;
          break;
        }
      }
      if (!baseRatio || anchorIdx === null) continue;
      const navAtAnchor = navValues[anchorIdx];
      // Scale: benchNAV = navAtAnchor * (ratio / baseRatio)
      const vals = labels.map(lbl => {
        const r = ratioMap[lbl];
        return r != null ? navAtAnchor * (r / baseRatio) : null;
      });
      series.push({
        name: _BENCH_LABELS[code] || code,
        type: 'line',
        data: vals.map(v => v === null ? '-' : v),
        smooth: 0.3,
        symbol: 'none',
        lineStyle: { color: _BENCH_COLORS[code], width: 1.5, type: 'dashed' },
        itemStyle: { color: _BENCH_COLORS[code] },
        connectNulls: true,
      });
    }
    return series;
  }

  const hasBench = Object.keys(_benchRatios).length > 0;
  const legendData = ['NAV', ...benchCodes.filter(c => _benchRatios[c]).map(c => _BENCH_LABELS[c] || c)];
  const textColor = cssToken('--text-secondary', '#888');
  const gridColor = cssToken('--border', '#333');
  const yZero = mobileChartMode ? false : document.getElementById('pfNavYZero')?.checked;

  // Let the tab display style settle before the lightweight renderer
  // measures the canvas. This prevents zero-size first renders when users
  // switch tabs quickly or the browser has not completed layout yet.
  const containerReady = await _waitForChartContainer(container);
  if (!containerReady && container.offsetParent === null) return;
  if (renderSeq !== _navChartRenderSeq) return;

  const initBenchSeries = buildBenchSeries(0);
  const ec = PortfolioTrendChart.create(container, {
    legend: hasBench ? {
      data: legendData,
      top: 0, right: 0,
      textStyle: { color: textColor, fontSize: 11 },
      itemWidth: 18, itemHeight: 2,
    } : undefined,
    grid: { left: 55, right: 12, top: hasBench ? 28 : 10, bottom: mobileChartMode ? 24 : 56 },
    dataZoom: mobileChartMode ? [] : [{ start: 0, end: 100 }],
    xAxis: {
      type: 'category', data: labels,
      axisLine: { lineStyle: { color: gridColor } },
      axisLabel: { color: textColor, fontSize: 10 },
      splitLine: { show: false },
    },
    yAxis: {
      type: 'value',
      min: yZero ? 0 : 'dataMin',
      axisLine: { show: false },
      axisLabel: {
        color: textColor,
        fontSize: 10,
        formatter: (v, step) => v.toLocaleString(undefined, {maximumFractionDigits:_pfAxisDigits(step)}),
      },
      splitLine: { lineStyle: { color: gridColor, width: 0.5 } },
    },
    tooltip: {
      trigger: 'axis',
      formatter(params) {
        let html = params[0] ? params[0].axisValueLabel : '';
        for (const p of params) {
          if (p.value == null || p.value === '-') continue;
          html += `<br/><span style="display:inline-block;width:10px;height:10px;border-radius:50%;background:${p.color};margin-right:4px;"></span>${p.seriesName}: ${Number(p.value).toFixed(2)}`;
        }
        return html;
      },
    },
    series: [
      {
        name: 'NAV',
        type: 'line',
        data: navValues.map(v => v === null ? '-' : v),
        smooth: 0.3,
        symbol: navValues.length > 30 ? 'none' : 'circle',
        symbolSize: navValues.length > 60 ? 0 : 4,
        lineStyle: { color: navColor, width: 2 },
        itemStyle: { color: navColor },
        areaStyle: {},
      },
      ...initBenchSeries,
    ],
  });

  // NAV and benchmarks share one Y-axis. Benchmarks are normalized to the
  // visible NAV start, then the common axis range includes every visible line.
  _navBenchSeriesForAxis = initBenchSeries.map(series => _chartDataToNumbers(series.data));
  _navChartSeriesForAxis = [navValues, ..._navBenchSeriesForAxis];
  const fullWindow = _chartZoomWindow(labels.length, 0, 100);
  _applyVisibleYAxis(ec, _navChartSeriesForAxis, fullWindow.startIdx, fullWindow.endIdx, !!yZero);
  _updateChartRangeLabel('pfNavRange', data, fullWindow.startIdx, fullWindow.endIdx);
  _updateNavBetaOverlay(labels, navValues, benchCodes, fullWindow.startIdx, fullWindow.endIdx);

  // On dataZoom change: (a) re-scale benchmark series to the new window,
  // (b) refresh the CAGR card so it reflects the visible period.
  //
  // Previously this listener only ran when hasBench was true — but the CAGR
  // card should react to zoom regardless of whether benchmarks are on, so
  // the listener is now installed unconditionally and internally guards the
  // benchmark-rescale path.
  {
    let _zoomTimer = null;
    ec.on('datazoom', () => {
      clearTimeout(_zoomTimer);
      _zoomTimer = setTimeout(() => {
        const opt = ec.getOption();
        const dz = opt?.dataZoom?.[0];
        const startPct = dz?.start ?? 0;
        const endPct = dz?.end ?? 100;
        const last = Math.max(0, labels.length - 1);
        const startIdx = Math.max(0, Math.min(last, Math.round(startPct / 100 * last)));
        const endIdx = Math.max(0, Math.min(last, Math.round(endPct / 100 * last)));

        if (hasBench) {
          const newBench = buildBenchSeries(startIdx);
          // Update only benchmark series (index 1+)
          const seriesUpdate = [{ data: navValues.map(v => v === null ? '-' : v) }, ...newBench];
          ec.setOption({ series: seriesUpdate });
          _navBenchSeriesForAxis = newBench.map(series => _chartDataToNumbers(series.data));
          _navChartSeriesForAxis = [navValues, ..._navBenchSeriesForAxis];
        } else {
          _navChartSeriesForAxis = [navValues];
          _navBenchSeriesForAxis = [];
        }

        const zoomYZero = !!document.getElementById('pfNavYZero')?.checked;
        _applyVisibleYAxis(ec, _navChartSeriesForAxis, startIdx, endIdx, zoomYZero);
        _updateChartRangeLabel('pfNavRange', data, startIdx, endIdx);
        _updateNavBetaOverlay(labels, navValues, benchCodes, startIdx, endIdx);
        _updateNavCagrCard(data, startIdx, endIdx);
      }, 80);
    });
  }

  _navChartInstance = ec;
  _kickChartResize(_navChartInstance);

  // 폰에서 탭 전환 직후 container 높이가 늦게 확정되는 경우가 있어
  // ResizeObserver 로 크기 확정 시점에 한 번 더 그린다.
  if (typeof ResizeObserver !== 'undefined') {
    const ro = new ResizeObserver(() => {
      if (_navChartInstance) _navChartInstance.resize();
    });
    ro.observe(container);
    _navChartResizeObserver = ro;
  }
}

function _toggleChartYZero(instance, checkboxId, data, seriesForAxis, rerender) {
  if (_isMobileChartMode() || !instance) return;
  const yZero = document.getElementById(checkboxId)?.checked;
  if (typeof instance.setOption !== 'function') {
    void rerender(data);
    return;
  }
  const { startIdx, endIdx } = _chartWindowFromInstance(instance, data.length);
  _applyVisibleYAxis(instance, seriesForAxis, startIdx, endIdx, !!yZero);
}

function onNavYZeroToggle() {
  _toggleChartYZero(_navChartInstance, 'pfNavYZero', _navChartData, _navChartSeriesForAxis, renderNavChart);
}

function onValueYZeroToggle() {
  _toggleChartYZero(_valueChartInstance, 'pfValueYZero', _valueChartData, _valueChartSeriesForAxis, renderValueChart);
}

function _zoomChartToDays(instance, data, days) {
  if (_isMobileChartMode()) return;
  if (!instance || !data.length || typeof instance.dispatchAction !== 'function') return;
  const total = data.length;
  const startIdx = _findLookbackIndexByDays(data, days);
  const fallbackIdx = Math.max(0, total - days - 1);
  const resolvedIdx = startIdx >= 0 ? startIdx : fallbackIdx;
  const startPct = total > 1 ? Math.max(0, Math.min(100, (resolvedIdx / (total - 1)) * 100)) : 0;
  instance.dispatchAction({ type: 'dataZoom', start: startPct, end: 100 });
}

function _navZoomToDays(days) {
  _zoomChartToDays(_navChartInstance, _navChartData, days);
}

function _valueZoomToDays(days) {
  _zoomChartToDays(_valueChartInstance, _valueChartData, days);
}

let _valueChartInstance = null;

async function renderValueChart(data) {
  const container = document.getElementById('pfValueChart');
  if (!container) return;
  const renderSeq = ++_valueChartRenderSeq;
  if (_valueChartInstance) { _valueChartInstance.dispose(); _valueChartInstance = null; }
  if (_valueChartResizeObserver) { _valueChartResizeObserver.disconnect(); _valueChartResizeObserver = null; }
  _valueChartData = data || [];
  _valueChartSeriesForAxis = [];

  const containerReady = await _waitForChartContainer(container);
  if (!containerReady && container.offsetParent === null) return;
  if (renderSeq !== _valueChartRenderSeq) return;

  // Stats cards
  const statsEl = document.getElementById('pfValueStats');
  if (statsEl) statsEl.innerHTML = '';

  if (!data.length) {
    container.innerHTML = '<div class="pf-chart-message">스냅샷 데이터가 없습니다.</div>';
    _updateChartRangeLabel('pfValueRange', [], 0, 0);
    return;
  }
  if (typeof PortfolioTrendChart === 'undefined') {
    container.innerHTML = '<div class="pf-chart-message">차트 렌더러를 불러오지 못했습니다.</div>';
    return;
  }

  // Convert values using per-day FX rate when available
  const fxValues = data.map(d => {
    if (PfStore.currency.unit === 'USD' && d.fx_usdkrw && d.fx_usdkrw > 0) return d.total_value / d.fx_usdkrw;
    if (PfStore.currency.unit === 'USD') return pfFx(d.total_value); // fallback to current rate
    return d.total_value;
  });

  // Color based on MoM
  const last30 = fxValues.slice(-30);
  const momPct = last30.length > 1
    ? ((fxValues[fxValues.length - 1] / last30[0]) - 1) * 100 : 0;
  const valColor = returnToColor(momPct, 10);

  const div = pfFxDivisor();
  const unit = pfFxUnit();
  const sym = pfFxSymbol();
  const mobileChartMode = _isMobileChartMode();

  const valYZero = mobileChartMode ? false : document.getElementById('pfValueYZero')?.checked;
  _valueChartInstance = PortfolioTrendChart.create(container, {
    grid: { left: 68, right: 12, top: 10, bottom: mobileChartMode ? 24 : 56 },
    dataZoom: mobileChartMode ? [] : [{ start: 0, end: 100 }],
    xAxis: { type: 'category', data: data.map(d => d.date) },
    yAxis: {
      type: 'value',
      min: valYZero ? 0 : 'dataMin',
      axisLabel: { formatter: (v, step) => sym + (v / div).toFixed(_pfAxisDigits(step / div, unit === 'M' ? 2 : 0)) + unit },
    },
    series: [{
      name: '평가금액',
      type: 'line',
      data: fxValues.map(v => Math.round(v)),
      smooth: 0.3,
      symbol: 'none',
      lineStyle: { color: valColor, width: 2 },
      itemStyle: { color: valColor },
      areaStyle: {},
    }],
  });
  _kickChartResize(_valueChartInstance);
  _valueChartSeriesForAxis = [fxValues.map(v => Math.round(v))];
  const fullWindow = _chartZoomWindow(data.length, 0, 100);
  _applyVisibleYAxis(_valueChartInstance, _valueChartSeriesForAxis, fullWindow.startIdx, fullWindow.endIdx, !!valYZero);
  _updateChartRangeLabel('pfValueRange', data, fullWindow.startIdx, fullWindow.endIdx);

  // NAV 차트와 동일한 ResizeObserver — 폰 탭 전환 시 init 타이밍 보정.
  if (typeof ResizeObserver !== 'undefined' && _valueChartInstance) {
    const ro = new ResizeObserver(() => {
      if (_valueChartInstance && _valueChartInstance.resize) _valueChartInstance.resize();
    });
    ro.observe(container);
    _valueChartResizeObserver = ro;
  }

  // Value stats cards — use FX-converted values
  if (statsEl) {
    const fxLast365 = _valuesWithinCalendarDays(data, fxValues, 365);
    const min52 = Math.min(...fxLast365);
    const max52 = Math.max(...fxLast365);

    // YoY (using FX-adjusted values)
    const yoyPct = _periodPctByCalendarDays(data, fxValues, 365);

    // CAGR using FX-adjusted values
    const valTotalDays = data.length > 1 ? (new Date(data[data.length - 1].date) - new Date(data[0].date)) / 86400000 : 0;
    const valTotalYears = valTotalDays / 365;
    const _latestFxVal = fxValues[fxValues.length - 1];
    const _firstFxVal = fxValues[0];
    const acctReturn = valTotalYears > 0 && _firstFxVal > 0
      ? ((_latestFxVal - _firstFxVal) / _firstFxVal * 100) / valTotalYears : null;

    const fmtVal = v => PfStore.currency.unit === 'USD' ? '$' + Number(v.toFixed(0)).toLocaleString() : fmtKrw(Math.round(v));
    const pct7 = _periodPctByCalendarDays(data, fxValues, 7);
    const pct30 = _periodPctByCalendarDays(data, fxValues, 30);
    const pct90 = _periodPctByCalendarDays(data, fxValues, 90);
    const items = [
      { label: mobileChartMode ? '마지막 평가액' : '전일 평가금액', val: fmtVal(_latestFxVal) },
      { label: '최근 7일', val: pct7 !== null ? fmtPct(pct7) : '-', cls: returnClass(pct7), days: 7 },
      { label: '최근 30일', val: pct30 !== null ? fmtPct(pct30) : '-', cls: returnClass(pct30), days: 30 },
      { label: '최근 90일', val: pct90 !== null ? fmtPct(pct90) : '-', cls: returnClass(pct90), days: 90 },
      { label: '52주 최저', role:'range', val: fmtVal(min52), days: 365 },
      { label: '52주 최고', role:'range', val: fmtVal(max52), days: 365 },
      { label: 'YoY', role: 'year', val: yoyPct !== null ? fmtPct(yoyPct) : '-', cls: returnClass(yoyPct), days: 365 },
      // role='cagr' is the hook _updateValueCagrCard() latches onto when
      // the 평가금액 chart dataZoom moves.
      { label: 'CAGR', val: acctReturn !== null ? fmtPct(acctReturn) : '-', cls: returnClass(acctReturn), role: 'cagr' },
    ];
    const displayItems = mobileChartMode ? _pfMobileStats(items) : items;
    statsEl.innerHTML = displayItems.map(p => {
      const role = p.role ? ` data-role="${p.role}"` : '';
      const zoomable = p.days && !mobileChartMode ? ` js-pf-value-zoom" data-zoom-days="${p.days}" style="cursor:pointer;` : '';
      return `<div class="pf-nav-ret-card${zoomable}"${role}><div class="pf-nav-ret-label">${p.label}</div><div class="pf-nav-ret-value ${p.cls || ''}">${p.val}</div></div>`;
    }).join('');
  }

  // On dataZoom change, refresh the CAGR card for the visible window. The
  // uPlot mobile path doesn't expose `on` — skip there (no dataZoom UI).
  if (_valueChartInstance && typeof _valueChartInstance.on === 'function') {
    let _zoomTimer = null;
    _valueChartInstance.on('datazoom', () => {
      clearTimeout(_zoomTimer);
      _zoomTimer = setTimeout(() => {
        const opt = _valueChartInstance.getOption();
        const dz = opt?.dataZoom?.[0];
        const startPct = dz?.start ?? 0;
        const endPct = dz?.end ?? 100;
        const last = Math.max(0, data.length - 1);
        const startIdx = Math.max(0, Math.min(last, Math.round(startPct / 100 * last)));
        const endIdx = Math.max(0, Math.min(last, Math.round(endPct / 100 * last)));
        _applyVisibleYAxis(_valueChartInstance, _valueChartSeriesForAxis, startIdx, endIdx, !!document.getElementById('pfValueYZero')?.checked);
        _updateChartRangeLabel('pfValueRange', data, startIdx, endIdx);
        _updateValueCagrCard(data, fxValues, startIdx, endIdx);
      }, 80);
    });
  }
}

// Update ONLY the CAGR card in #pfValueStats for the visible window
// [startIdx..endIdx]. Uses the closure-captured fxValues so the FX-adjusted
// math stays consistent with the snapshot renderValueChart computed at the
// top of the function.
function _updateValueCagrCard(data, fxValues, startIdx, endIdx) {
  const root = document.getElementById('pfValueStats');
  if (!root) return;
  const card = root.querySelector('[data-role="cagr"]');
  if (!card) return;
  const labelEl = card.querySelector('.pf-nav-ret-label');
  const valEl = card.querySelector('.pf-nav-ret-value');
  if (!labelEl || !valEl) return;

  const isFull = startIdx === 0 && endIdx === data.length - 1;
  labelEl.textContent = isFull ? 'CAGR' : 'CAGR (구간)';

  const first = fxValues[startIdx];
  const last = fxValues[endIdx];
  if (endIdx <= startIdx || first == null || last == null || !(first > 0)) {
    valEl.textContent = '-';
    valEl.className = 'pf-nav-ret-value';
    return;
  }
  const days = (new Date(data[endIdx].date) - new Date(data[startIdx].date)) / 86400000;
  const years = days / 365;
  if (!(years > 0)) {
    valEl.textContent = '-';
    valEl.className = 'pf-nav-ret-value';
    return;
  }
  const cagr = ((last - first) / first * 100) / years;
  valEl.textContent = fmtPct(cagr);
  valEl.className = 'pf-nav-ret-value ' + (returnClass(cagr) || '');
}

function renderNavReturns(data) {
  const el = document.getElementById('pfNavReturns');
  if (!el || !data.length) { if (el) el.innerHTML = ''; return; }
  const mobileChartMode = _isMobileChartMode();

  const _nav = d => {
    const value = d.return_nav ?? d.nav;
    if (PfStore.currency.unit === 'USD' && d.fx_usdkrw && d.fx_usdkrw > 0) return value / d.fx_usdkrw;
    return value;
  };

  const latest = data[data.length - 1];
  const latestNav = _nav(latest);
  const firstNav = _nav(data[0]);
  const navValues = data.map(_nav);

  const pct7 = _periodPctByCalendarDays(data, navValues, 7);
  const pct30 = _periodPctByCalendarDays(data, navValues, 30);
  const pct90 = _periodPctByCalendarDays(data, navValues, 90);

  // 52-week range
  const navs52 = _valuesWithinCalendarDays(data, navValues, 365);
  const min52 = Math.min(...navs52);
  const max52 = Math.max(...navs52);

  // YoY
  const yoyPct = _periodPctByCalendarDays(data, navValues, 365);

  // CAGR
  const totalDays = data.length > 1 ? (new Date(latest.date) - new Date(data[0].date)) / 86400000 : 0;
  const totalYears = totalDays / 365;
  const annualizedPct = totalYears > 0
    ? ((latestNav - firstNav) / firstNav * 100) / totalYears : null;

  const items = [
    { label: '실제 NAV', val: ((PfStore.currency.unit === 'USD' && latest.fx_usdkrw > 0) ? latest.nav / latest.fx_usdkrw : latest.nav).toFixed(2), role: 'unit-nav' },
    { label: '최근 7일', val: pct7 !== null ? fmtPct(pct7) : '-', cls: returnClass(pct7), days: 7 },
    { label: '최근 30일', val: pct30 !== null ? fmtPct(pct30) : '-', cls: returnClass(pct30), days: 30 },
    { label: '최근 90일', val: pct90 !== null ? fmtPct(pct90) : '-', cls: returnClass(pct90), days: 90 },
    { label: '52주 최저', role:'range', val: min52.toFixed(2), days: 365 },
    { label: '52주 최고', role:'range', val: max52.toFixed(2), days: 365 },
    { label: 'YoY', role: 'year', val: yoyPct !== null ? fmtPct(yoyPct) : '-', cls: returnClass(yoyPct), days: 365 },
    // role='cagr' lets _updateNavCagrCard() find this specific card when
    // the NAV chart's dataZoom changes, so the value reflects the visible
    // window instead of the full-history snapshot.
    { label: 'CAGR', val: annualizedPct !== null ? fmtPct(annualizedPct) : '-', cls: returnClass(annualizedPct), role: 'cagr' },
  ];
  const displayItems = mobileChartMode ? _pfMobileStats(items) : items;
  el.innerHTML = displayItems.map(p => {
    const zoomable = p.days && !mobileChartMode ? ` js-pf-nav-zoom" data-zoom-days="${p.days}" style="cursor:pointer;` : '';
    const role = p.role ? ` data-role="${p.role}"` : '';
    return `<div class="pf-nav-ret-card${zoomable}"${role}><div class="pf-nav-ret-label">${p.label}</div><div class="pf-nav-ret-value ${p.cls || ''}">${p.val}</div></div>`;
  }).join('');
}

// Update ONLY the CAGR card in #pfNavReturns to reflect the visible window
// [startIdx..endIdx] on the NAV chart. Called on every debounced dataZoom
// event. When the full range is selected the label stays plain "CAGR";
// when zoomed in it becomes "CAGR (구간)" so the user knows the value is
// no longer full-history.
function _updateNavCagrCard(data, startIdx, endIdx) {
  const root = document.getElementById('pfNavReturns');
  if (!root) return;
  const card = root.querySelector('[data-role="cagr"]');
  if (!card) return;
  const labelEl = card.querySelector('.pf-nav-ret-label');
  const valEl = card.querySelector('.pf-nav-ret-value');
  if (!labelEl || !valEl) return;

  const isFull = startIdx === 0 && endIdx === data.length - 1;
  labelEl.textContent = isFull ? 'CAGR' : 'CAGR (구간)';

  if (endIdx <= startIdx || !data[startIdx] || !data[endIdx]) {
    valEl.textContent = '-';
    valEl.className = 'pf-nav-ret-value';
    return;
  }
  // Same FX-aware accessor renderNavReturns uses — keep the two in sync so
  // switching the display currency is reflected in the zoomed CAGR too.
  const _nav = d => (PfStore.currency.unit === 'USD' && d.fx_usdkrw && d.fx_usdkrw > 0) ? (d.return_nav ?? d.nav) / d.fx_usdkrw : (d.return_nav ?? d.nav);
  const firstNav = _nav(data[startIdx]);
  const lastNav = _nav(data[endIdx]);
  const days = (new Date(data[endIdx].date) - new Date(data[startIdx].date)) / 86400000;
  const years = days / 365;
  if (!(years > 0) || !(firstNav > 0)) {
    valEl.textContent = '-';
    valEl.className = 'pf-nav-ret-value';
    return;
  }
  // Matches renderNavReturns' "simple annualized" formula (not compound
  // CAGR) — keeps the zoomed value numerically comparable to the initial
  // full-range value on the same card.
  const cagr = ((lastNav - firstNav) / firstNav * 100) / years;
  valEl.textContent = fmtPct(cagr);
  valEl.className = 'pf-nav-ret-value ' + (returnClass(cagr) || '');
}
