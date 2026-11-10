/**
 * chart_core.js — Shared base class for PACavanza chart applications.
 * Subclasses override: getStatusChartManager(), initialize(), handleWsMessage()
 */
class PACChartApp {
  constructor() {
    this.INTERVAL_SECONDS = 5 * 60;
    this._countdownTimerId = null;
    this._countdownEndTime = null;
  }

  // ── Logging ───────────────────────────────────────────────────────
  _log(...a) { console.log("[pac-chart]", ...a); }
  _warn(...a) { console.warn("[pac-chart]", ...a); }
  _error(...a) { console.error("[pac-chart]", ...a); }

  static patchPositionDrawing(drawing, toolType) {
    if (!drawing || (toolType !== 'long-position' && toolType !== 'short-position')) return;
    const origPV = drawing.paneViews.bind(drawing);
    drawing.paneViews = () => {
      const views = origPV();
      return views.map(v => {
        const origR = v.renderer.bind(v);
        return {
          zOrder: v.zOrder.bind(v),
          renderer: () => {
            const r = origR();
            if (!r || !r.drawImpl) return r;
            const origDrawImpl = r.drawImpl.bind(r);
            return {
              draw: (target) => {
                target.useBitmapCoordinateSpace((scope) => {
                  const ctx = scope.context;
                  const realStrokeRect = ctx.strokeRect.bind(ctx);
                  const realBeginPath = ctx.beginPath.bind(ctx);
                  const realMoveTo = ctx.moveTo.bind(ctx);
                  const realLineTo = ctx.lineTo.bind(ctx);
                  const realStroke = ctx.stroke.bind(ctx);

                  ctx.strokeRect = (x, y, w, h) => {
                    realBeginPath();
                    realMoveTo(x, y);
                    realLineTo(x + w, y);
                    realStroke();

                    realBeginPath();
                    realMoveTo(x, y + h);
                    realLineTo(x + w, y + h);
                    realStroke();
                  };

                  origDrawImpl(scope);

                  ctx.strokeRect = realStrokeRect;
                });
              }
            };
          }
        };
      });
    };
  }

  // ── Chart Manager Factory ─────────────────────────────────────────
  createChartManager(containerId, options = {}) {
    const container = document.getElementById(containerId);
    if (!container) return null;

    const chart = LightweightCharts.createChart(container, {
      width: container.clientWidth,
      height: container.clientHeight,
      layout: { textColor: "#d1d4dc", background: { type: "Solid", color: "#000000ff" } },
      grid: { vertLines: { color: "transparent" }, horzLines: { color: "transparent" } },
      rightPriceScale: { scaleMargins: { top: 0.2, bottom: 0.2 } },
      timeScale: { timeVisible: true, secondsVisible: false, barSpacing: 6, minBarSpacing: 3 },
    });

    const candleSeries = chart.addSeries(LightweightCharts.CandlestickSeries, {
      upColor: "#4caf50", downColor: "#f44336",
      borderDownColor: "#f44336", borderUpColor: "#4caf50",
      wickDownColor: "#f44336", wickUpColor: "#4caf50",
    });
    const ema20Series = chart.addSeries(LightweightCharts.LineSeries, { color: "#6bebffff", lineWidth: 1, crosshairMarkerVisible: false, lastValueVisible: false, priceLineVisible: false });
    const whitespaceSeries = chart.addSeries(LightweightCharts.LineSeries, {
      color: "rgba(0, 0, 0, 0)",
      crosshairMarkerVisible: false,
      lastValueVisible: false,
      priceLineVisible: false,
    });

    let volumeSeries = null;
    let volSmaSeries = null;
    if (options.enableVolume) {
      volumeSeries = chart.addSeries(LightweightCharts.HistogramSeries, {
        priceFormat: { type: "volume" },
        priceScaleId: "volume",
        lastValueVisible: true,
        priceLineVisible: false,
      });
      chart.priceScale("volume").applyOptions({
        scaleMargins: { top: 0.8, bottom: 0 },
        visible: false,
      });
    }

    let rvolSeries = null;
    if (options.enableRvol) {
      rvolSeries = chart.addSeries(LightweightCharts.HistogramSeries, {
        title: "",
        base: 1.0,
        priceFormat: {
          type: "custom",
          formatter: (val) => val.toFixed(2),
        },
        priceScaleId: "right",
        lastValueVisible: true,
        priceLineVisible: false,
        autoscaleInfoProvider: (original) => {
          const res = original();
          if (res !== null && res.priceRange !== null) {
            return {
              priceRange: {
                minValue: Math.min(0.8, res.priceRange.minValue),
                maxValue: Math.max(1.5, res.priceRange.maxValue),
              },
              margins: res.margins,
            };
          }
          return res;
        },
      }, 1);

      rvolSeries.createPriceLine({
        price: 1.0,
        color: "rgba(120, 123, 134, 0.5)",
        lineWidth: 1,
        lineStyle: LightweightCharts.LineStyle.Solid,
        axisLabelVisible: true,
        title: "",
      });

      const panes = chart.panes();
      if (panes && panes.length >= 2) {
        panes[0].setStretchFactor(4);
        panes[1].setStretchFactor(1);
      }
    }

    const state = {
      chart,
      series: {
        candle: candleSeries,
        ema20: ema20Series,
        whitespace: whitespaceSeries,
        volume: volumeSeries,
        volSma: volSmaSeries,
        rvol: rvolSeries,
      },
      drawingManager: null,
      toolRegistry: null,
      autoRays: { yh: null, yl: null, th: null, tl: null },
      data: new Map(),
      ema20Data: new Map(),
      volSmaData: new Map(),
      rvolData: new Map(),
      dayCumVolMap: new Map(),
      tradingDays: [],
      lastBarTime: null,
      lastEMAValue: null,
      lastEMATime: null,
      highLowState: {
        currentDay: null,
        currentHigh: -Infinity, currentHighTime: null,
        currentLow: Infinity, currentLowTime: null,
        yesterdayHigh: null, yesterdayHighTime: null,
        yesterdayLow: null, yesterdayLowTime: null
      },
      groupingState: { sessionTZ: null, sessionOpenMinutes: null, sessionCloseMinutes: null, count: 0, bar_group_count: 0, currentDay: null },
      barGroupMap: new Map(),
      currentInstrument: null,
      toolTipElement: document.getElementById(options.toolTipId),
    };

    chart.subscribeCrosshairMove((param) => {
      const tt = state.toolTipElement;
      if (!tt) return;
      if (window.IBKR_CONNECTED === false) {
        tt.innerHTML = '<span style="color:#f44336; font-weight:bold;">IBKR disconnected</span>';
        return;
      }
      if (!param.point || !param.time || param.point.x < 0 || param.point.y < 0) {
        const sorted = Array.from(state.data.values()).sort((a, b) => a.time - b.time);
        const last = sorted[sorted.length - 1];
        if (last) {
          const bg = state.barGroupMap.get(last.time);
          tt.innerHTML = this.formatBarInfo(last, bg);
        } else {
          tt.innerHTML = this.formatBarInfo(null);
        }
        return;
      }
      const cData = param.seriesData.get(candleSeries);
      if (!cData || cData.open === undefined) {
        const sorted = Array.from(state.data.values()).sort((a, b) => a.time - b.time);
        const last = sorted[sorted.length - 1];
        if (last) {
          const bg = state.barGroupMap.get(last.time);
          tt.innerHTML = this.formatBarInfo(last, bg);
        } else {
          tt.innerHTML = this.formatBarInfo(null);
        }
        return;
      }
      const bg = state.barGroupMap.get(cData.time);
      tt.innerHTML = this.formatBarInfo(cData, bg);
    });

    new ResizeObserver(() => {
      if (container) chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
    }).observe(container);

    if (window.LightweightChartsDrawing) {
      state.drawingManager = new window.LightweightChartsDrawing.DrawingManager();
      state.drawingManager.attach(chart, candleSeries, container);
      state.toolRegistry = window.LightweightChartsDrawing.getToolRegistry();
    }

    // Fix for custom drawings: Disable chart panning if the user mousedowns on a drawing.
    // LightweightChartsDrawing changes the cursor on the container/canvas when hovering a drawing.
    if (container) {
      container.addEventListener('mousedown', (e) => {
        if (!state.drawingManager) return;
        const cursor = e.target.style.cursor || window.getComputedStyle(e.target).cursor;
        // 'crosshair', 'default', 'auto' mean empty space. Anything else (pointer, move, ns-resize, etc.) means drawing interaction.
        if (cursor && !['crosshair', 'default', 'auto'].includes(cursor)) {
          chart.applyOptions({ handleScroll: false });
          const onMouseUp = () => {
            chart.applyOptions({ handleScroll: true });
            window.removeEventListener('mouseup', onMouseUp, { capture: true });
          };
          window.addEventListener('mouseup', onMouseUp, { capture: true });
        }
      }, { capture: true });
    }

    return state;
  }

  formatBarInfo(cData, barIndex) {
    if (!cData || cData.open === undefined) {
      return [
        `<span style="color:#ddd">O:-</span>`,
        `<span style="color:#4caf50">H:-</span>`,
        `<span style="color:#f44336">L:-</span>`,
        `<span style="color:#ddd">C:-</span>`,
        `<span style="color:#ff9900; font-weight:bold;">Bar -</span>`,
      ].join(" ");
    }
    const bg = barIndex !== undefined ? barIndex : "-";
    return [
      `<span style="color:#ddd">O:${cData.open.toFixed(2)}</span>`,
      `<span style="color:#4caf50">H:${cData.high.toFixed(2)}</span>`,
      `<span style="color:#f44336">L:${cData.low.toFixed(2)}</span>`,
      `<span style="color:#ddd">C:${cData.close.toFixed(2)}</span>`,
      `<span style="color:#ff9900; font-weight:bold;">Bar ${bg}</span>`,
    ].join(" ");
  }

  // ── Time Helpers ──────────────────────────────────────────────────
  isoToLWTime(iso) { return Math.floor(Date.parse(iso) / 1000); }

  /**
   * Convert a unix timestamp into local calendar parts for the given time zone.
   *
   * Performance: constructing an Intl.DateTimeFormat is very expensive, and this
   * helper is called for every bar on every tick (grouping, RVOL, trading hours).
   * The formatter is therefore cached per time zone and the result is memoized
   * per (timeZone, timestamp). The returned object is shared and frozen, so
   * callers must treat it as read-only.
   */
  getLocalParts(unixSeconds, timeZone) {
    const cacheKey = `${timeZone}|${unixSeconds}`;
    const cache = PACChartApp._localPartsCache;
    const cached = cache.get(cacheKey);
    if (cached) return cached;

    let fmt = PACChartApp._dtfCache.get(timeZone);
    if (!fmt) {
      fmt = new Intl.DateTimeFormat("en-GB", {
        timeZone, hour12: false,
        year: "numeric", month: "2-digit", day: "2-digit",
        hour: "2-digit", minute: "2-digit", second: "2-digit",
      });
      PACChartApp._dtfCache.set(timeZone, fmt);
    }

    const map = {};
    fmt.formatToParts(new Date(unixSeconds * 1000)).forEach((p) => (map[p.type] = p.value));
    const result = Object.freeze({
      year: parseInt(map.year, 10), month: parseInt(map.month, 10), day: parseInt(map.day, 10),
      hour: parseInt(map.hour, 10), minute: parseInt(map.minute, 10), second: parseInt(map.second, 10),
      ymd: `${map.year}-${map.month}-${map.day}`,
    });

    // Bound memory: bars are a few thousand, so this limit is rarely reached.
    if (cache.size >= PACChartApp.LOCAL_PARTS_CACHE_MAX) cache.clear();
    cache.set(cacheKey, result);
    return result;
  }

  hhmmToMinutes(hhmm) {
    if (!hhmm) return null;
    const [h, m] = hhmm.split(":").map((s) => parseInt(s, 10));
    return h * 60 + (isNaN(m) ? 0 : m);
  }

  isTradingHoursForBar(unixSeconds, gState) {
    if (!gState.sessionTZ || gState.sessionOpenMinutes == null || gState.sessionCloseMinutes == null) return false;
    const { hour, minute } = this.getLocalParts(unixSeconds, gState.sessionTZ);
    const mins = hour * 60 + minute;
    return mins >= gState.sessionOpenMinutes && mins < gState.sessionCloseMinutes;
  }

  // ── Countdown ─────────────────────────────────────────────────────
  formatMMSS(sec) {
    if (sec < 0) sec = 0;
    return `${Math.floor(sec / 60)}:${String(sec % 60).padStart(2, "0")}`;
  }

  _updateCountdownDisplay() {
    if (this._statusMessageActive) return;
    if (!this._countdownEndTime) return;
    const rem = this._countdownEndTime - Math.floor(Date.now() / 1000);
    const el = document.getElementById("status");
    if (!el) return;
    if (rem <= 0) {
      el.textContent = "0:00";
      this.clearCountdown();
      this.ensureMarketCountdown(this.getStatusChartManager().groupingState);
      return;
    }
    el.textContent = this.formatMMSS(rem);
  }

  showStatusMessage(msg, durationMs = 3000) {
    const el = document.getElementById("status");
    if (!el) return;
    el.textContent = msg;
    this._statusMessageActive = true;
    if (this._statusMessageTimeout) clearTimeout(this._statusMessageTimeout);
    this._statusMessageTimeout = setTimeout(() => {
      this._statusMessageActive = false;
      // Force an immediate update so the countdown reappears instantly
      if (!this._countdownEndTime) {
        this.clearCountdown(true);
      } else {
        this._updateCountdownDisplay();
      }
    }, durationMs);
  }

  startCountdownForBar(endUnixSeconds, sessionConfig) {
    if (!sessionConfig || !sessionConfig.sessionTZ) return;
    const now = Math.floor(Date.now() / 1000);
    if (!this.isTradingHoursForBar(now, sessionConfig)) {
      if (!this._statusMessageActive) {
        document.getElementById("status").textContent = "🔴 Mkt";
      }
      return;
    }
    let end = Number(endUnixSeconds);
    if (!Number.isFinite(end) || end <= now) end = now + this.INTERVAL_SECONDS;
    if (this._countdownEndTime === end && this._countdownTimerId) return;
    this.clearCountdown(false);
    this._countdownEndTime = end;
    this._updateCountdownDisplay();
    this._countdownTimerId = setInterval(() => this._updateCountdownDisplay(), 1000);
  }

  clearCountdown(setMarketMessage = true) {
    if (this._countdownTimerId) { clearInterval(this._countdownTimerId); this._countdownTimerId = null; }
    this._countdownEndTime = null;
    if (setMarketMessage && !this._statusMessageActive) {
      const el = document.getElementById("status");
      const gs = this.getStatusChartManager().groupingState;
      if (gs.sessionTZ) {
        el.textContent = this.isTradingHoursForBar(Math.floor(Date.now() / 1000), gs) ? "🟢 Mkt" : "🔴 Mkt";
      } else {
        el.textContent = "Disconnected";
      }
    }
  }

  ensureMarketCountdown(groupingState) {
    if (!groupingState || !groupingState.sessionTZ) return;
    const now = Math.floor(Date.now() / 1000);
    if (!this.isTradingHoursForBar(now, groupingState)) { this.clearCountdown(true); return; }
    const barStart = Math.floor(now / this.INTERVAL_SECONDS) * this.INTERVAL_SECONDS;
    this.startCountdownForBar(barStart + this.INTERVAL_SECONDS, groupingState);
  }

  // ── EMA ───────────────────────────────────────────────────────────
  calculateHistoricalEMA20(bars) {
    if (bars.length < 20) return [];
    const k = 2 / 21;
    let ema = bars.slice(0, 20).reduce((s, b) => s + b.close, 0) / 20;
    const result = [{ time: bars[19].time, value: ema }];
    for (let i = 20; i < bars.length; i++) {
      ema = (bars[i].close - ema) * k + ema;
      result.push({ time: bars[i].time, value: ema });
    }
    return result;
  }

  updateEMA20Incremental(cm, newClose, newTime) {
    if (cm.ema20Data.size === 0) return;
    const k = 2 / 21;
    const keys = Array.from(cm.ema20Data.keys()).sort((a, b) => a - b);
    let prevEMA = null;
    for (let i = keys.length - 1; i >= 0; i--) {
      if (keys[i] < newTime) { prevEMA = cm.ema20Data.get(keys[i]); break; }
    }
    if (prevEMA === null) {
      if (cm.lastEMAValue !== null && cm.lastEMATime !== null && cm.lastEMATime < newTime) prevEMA = cm.lastEMAValue;
      else return;
    }
    const newEMA = (newClose - prevEMA) * k + prevEMA;
    cm.ema20Data.set(newTime, newEMA);
    cm.lastEMAValue = newEMA;
    cm.lastEMATime = newTime;
    cm.series.ema20.update({ time: newTime, value: newEMA });
  }

  // ── High/Low (Drawing Rays) ──────────────────────────────────────
  _setRay(cm, key, time, price, color, lineStyle) {
    if (!cm.drawingManager || !cm.toolRegistry) return;

    if (cm.autoRays[key]) {
      cm.drawingManager.removeDrawing(cm.autoRays[key]);
      cm.autoRays[key] = null;
    }
    if (price === null || price === -Infinity || price === Infinity || time === null) return;

    const id = `auto-ray-${key}`;
    const anchors = [{ time, price }];
    const style = { lineColor: color, lineWidth: 1, lineStyle };
    const opts = { showPrice: false };

    const drawing = cm.toolRegistry.createDrawing('horizontal-ray', id, anchors, style, opts);
    if (drawing) {
      // Patch renderer to suppress the anchor dot and direction arrow.
      // The library renderer calls ctx.fill() twice after the line:
      //   1) filled circle at anchor (arc + fill)
      //   2) filled arrowhead triangle (moveTo/lineTo + closePath + fill)
      // We intercept by wrapping paneViews so our custom renderer skips those.
      const origPaneViews = drawing.paneViews.bind(drawing);
      drawing.paneViews = () => {
        const views = origPaneViews();
        return views.map(v => {
          const origRenderer = v.renderer.bind(v);
          return {
            zOrder: v.zOrder.bind(v),
            renderer: () => {
              const r = origRenderer();
              if (!r || !r.draw) return r;
              const origDraw = r.draw.bind(r);
              return {
                draw: (target) => {
                  target.useBitmapCoordinateSpace((scope) => {
                    const ctx = scope.context;
                    // Suppress all fill() calls (dot + arrow) while keeping stroke (the line)
                    const realFill = ctx.fill.bind(ctx);
                    ctx.fill = () => { }; // no-op: skip dot and arrowhead fills
                    // Call original drawImpl via the scope
                    if (r.drawImpl) {
                      r.drawImpl(scope);
                    }
                    ctx.fill = realFill;
                  });
                }
              };
            }
          };
        });
      };
      cm.drawingManager.addDrawing(drawing);
      cm.autoRays[key] = id;
    }
  }

  _syncHighLowRays(cm) {
    const hl = cm.highLowState;
    // Yesterday high/low — dotted, purple
    this._setRay(cm, 'yh', hl.yesterdayHighTime, hl.yesterdayHigh, '#8929ffff', LightweightCharts.LineStyle.Dotted);
    this._setRay(cm, 'yl', hl.yesterdayLowTime, hl.yesterdayLow, '#8929ffff', LightweightCharts.LineStyle.Dotted);
    // Today high/low — dashed, orange
    this._setRay(cm, 'th', hl.currentHighTime, hl.currentHigh, '#c04d00ff', LightweightCharts.LineStyle.Dashed);
    this._setRay(cm, 'tl', hl.currentLowTime, hl.currentLow, '#c04d00ff', LightweightCharts.LineStyle.Dashed);
  }

  calculateHistoryHighLow(cm, bars) {
    if (!bars || bars.length === 0 || !cm.groupingState.sessionTZ) return;
    let scanDay = null, scanHigh = -Infinity, scanLow = Infinity, prevH = null, prevL = null;
    let scanHighTime = null, scanLowTime = null, prevHTime = null, prevLTime = null;
    for (const bar of bars) {
      const { ymd } = this.getLocalParts(bar.time, cm.groupingState.sessionTZ);
      if (ymd !== scanDay) {
        if (scanDay !== null) {
          prevH = scanHigh; prevL = scanLow;
          prevHTime = scanHighTime; prevLTime = scanLowTime;
        }
        scanDay = ymd;
        scanHigh = -Infinity; scanLow = Infinity;
        scanHighTime = null; scanLowTime = null;
      }
      if (bar.high > scanHigh) { scanHigh = bar.high; scanHighTime = bar.time; }
      if (bar.low < scanLow) { scanLow = bar.low; scanLowTime = bar.time; }
    }
    cm.highLowState = {
      currentDay: scanDay,
      currentHigh: scanHigh, currentHighTime: scanHighTime,
      currentLow: scanLow, currentLowTime: scanLowTime,
      yesterdayHigh: prevH, yesterdayHighTime: prevHTime,
      yesterdayLow: prevL, yesterdayLowTime: prevLTime
    };
    this._syncHighLowRays(cm);
  }

  updateHighLowIncremental(cm, bar) {
    if (!cm.groupingState.sessionTZ) return;
    const { ymd } = this.getLocalParts(bar.time, cm.groupingState.sessionTZ);
    let changed = false;
    if (ymd !== cm.highLowState.currentDay) {
      if (cm.highLowState.currentDay !== null) {
        cm.highLowState.yesterdayHigh = cm.highLowState.currentHigh;
        cm.highLowState.yesterdayHighTime = cm.highLowState.currentHighTime;
        cm.highLowState.yesterdayLow = cm.highLowState.currentLow;
        cm.highLowState.yesterdayLowTime = cm.highLowState.currentLowTime;
      }
      cm.highLowState.currentDay = ymd;
      cm.highLowState.currentHigh = -Infinity;
      cm.highLowState.currentHighTime = null;
      cm.highLowState.currentLow = Infinity;
      cm.highLowState.currentLowTime = null;
      changed = true;
    }
    if (bar.high > cm.highLowState.currentHigh) {
      cm.highLowState.currentHigh = bar.high;
      cm.highLowState.currentHighTime = bar.time;
      changed = true;
    }
    if (bar.low < cm.highLowState.currentLow) {
      cm.highLowState.currentLow = bar.low;
      cm.highLowState.currentLowTime = bar.time;
      changed = true;
    }
    if (changed) this._syncHighLowRays(cm);
  }

  // ── Grouping ──────────────────────────────────────────────────────
  processBarForGrouping(cm, barObj) {
    if (!cm.groupingState.sessionTZ || !barObj || !barObj.time) return;
    const { ymd, hour, minute, second } = this.getLocalParts(barObj.time, cm.groupingState.sessionTZ);
    if (cm.groupingState.currentDay !== ymd) {
      cm.groupingState.currentDay = ymd;
      cm.groupingState.count = 0;
      cm.groupingState.bar_group_count = 0;
    }
    const isOpen = hour * 60 + minute === cm.groupingState.sessionOpenMinutes && second === 0;
    if (isOpen) {
      cm.groupingState.count = cm.groupingState.bar_group_count = 1;
    } else if (this.isTradingHoursForBar(barObj.time, cm.groupingState)) {
      cm.groupingState.count += 1;
      cm.groupingState.bar_group_count += 1;
    }
    cm.barGroupMap.set(barObj.time, cm.groupingState.bar_group_count);
  }

  // ── Data Loading ──────────────────────────────────────────────────
  async fetchHistory(instrument) {
    const res = await fetch(`/history/${encodeURIComponent(instrument)}?limit=3600`);
    if (!res.ok) throw new Error("history fetch failed: " + res.status);
    return res.json();
  }

  clearChartData(cm) {
    cm.data.clear(); cm.lastBarTime = null;
    cm.ema20Data.clear(); cm.lastEMAValue = null; cm.lastEMATime = null;
    cm.series.candle.setData([]); cm.series.ema20.setData([]);
    if (cm.series.whitespace) cm.series.whitespace.setData([]);
    if (cm.series.volume) cm.series.volume.setData([]);
    if (cm.series.volSma) cm.series.volSma.setData([]);
    if (cm.series.rvol) cm.series.rvol.setData([]);
    if (cm.volSmaData) cm.volSmaData.clear();
    if (cm.rvolData) cm.rvolData.clear();
    if (cm.dayCumVolMap) cm.dayCumVolMap.clear();
    cm.tradingDays = [];
    if (cm.drawingManager) {
      for (const key of ['yh', 'yl', 'th', 'tl']) {
        if (cm.autoRays[key]) {
          cm.drawingManager.removeDrawing(cm.autoRays[key]);
          cm.autoRays[key] = null;
        }
      }
    }
    cm.highLowState = {
      currentDay: null,
      currentHigh: -Infinity, currentHighTime: null,
      currentLow: Infinity, currentLowTime: null,
      yesterdayHigh: null, yesterdayHighTime: null,
      yesterdayLow: null, yesterdayLowTime: null
    };
    cm.barGroupMap.clear();
    cm.groupingState.count = cm.groupingState.bar_group_count = 0;
    cm.groupingState.currentDay = null;
  }

  setSessionConfig(cm, instrumentId, map) {
    const conf = map[instrumentId];
    if (!conf) { cm.groupingState.sessionTZ = null; return; }
    cm.groupingState.sessionTZ = conf.timezone || null;
    cm.groupingState.sessionOpenMinutes = this.hhmmToMinutes(conf.market_open);
    cm.groupingState.sessionCloseMinutes = this.hhmmToMinutes(conf.market_close);
  }

  async loadHistoryForInstrument(cm, instrumentId, instrumentMap) {
    this.clearChartData(cm);
    cm.currentInstrument = instrumentId;
    this.setSessionConfig(cm, instrumentId, instrumentMap);

    const bars = await this.fetchHistory(instrumentId);
    const barData = bars
      .map((b) => ({
        time: this.isoToLWTime(b.start_time),
        open: +b.open,
        high: +b.high,
        low: +b.low,
        close: +b.close,
        volume: +b.volume || 0,
      }))
      .filter((b) => b.open && !isNaN(b.open));

    cm.data.clear(); cm.ema20Data.clear();
    barData.forEach((b) => cm.data.set(b.time, b));
    const sorted = Array.from(cm.data.values()).sort((a, b) => a.time - b.time);

    if (sorted.length > 0) {
      sorted.forEach((b) => this.processBarForGrouping(cm, b));

      for (let i = 0; i < sorted.length; i++) {
        const bar = sorted[i];

        if (cm.groupingState.sessionTZ) {
          const { hour } = this.getLocalParts(bar.time, cm.groupingState.sessionTZ);
          if (hour >= 17) continue;
        }

        const barIndex = cm.barGroupMap.get(bar.time);
        if (!barIndex || barIndex <= 6) continue;

        const bodySize = Math.abs(bar.close - bar.open);
        const barSize = bar.high - bar.low;
        const isBull = bar.close > bar.open;
        const cond1 = bodySize >= 0.9 * barSize;
        const cond2 = isBull && bodySize >= 0.75 * barSize && bar.high === bar.close;
        const cond3 = !isBull && bodySize >= 0.75 * barSize && bar.low === bar.close;

        if (barSize > 0 && (cond1 || cond2 || cond3)) {
          const lookback = Math.min(20, barIndex - 1);
          let maxPrev = 0;
          let count = 0;
          for (let j = 1; j <= lookback; j++) {
            if (i - j < 0) break;
            const pBar = sorted[i - j];
            const pBody = Math.abs(pBar.close - pBar.open);
            if (pBody > maxPrev) maxPrev = pBody;
            count++;
          }
          if (count === lookback && bodySize > maxPrev) {
            bar.color = isBull ? "#0015ffff" : "#ffee00ff";
            bar.wickColor = isBull ? "#0dff00ff" : "#ff0000ff";
            bar.borderColor = isBull ? "#0dff00ff" : "#ff0000ff";
          }
        }
      }

      cm.series.candle.setData(sorted);
      cm.lastBarTime = sorted[sorted.length - 1].time;
      if (sorted.length >= 20) {
        const histEMA = this.calculateHistoricalEMA20(sorted);
        histEMA.forEach((e) => cm.ema20Data.set(e.time, e.value));
        cm.series.ema20.setData(histEMA);
        const last = histEMA[histEMA.length - 1];
        if (last) { cm.lastEMAValue = last.value; cm.lastEMATime = last.time; }
      }
      this.calculateVolumeIndicators(cm, sorted);
      this.calculateHistoryHighLow(cm, sorted);
      this._updateWhitespace(cm);
      const lastBar = sorted[sorted.length - 1];
      if (lastBar && cm.toolTipElement) {
        const bg = cm.barGroupMap.get(lastBar.time);
        cm.toolTipElement.innerHTML = this.formatBarInfo(lastBar, bg);
      }
    }
  }

  flattenInstruments(data) {
    const flat = {};
    for (const assetKey in data) {
      const assetData = data[assetKey];
      const common = {};
      if (assetData.timezone) common.timezone = assetData.timezone;
      if (assetData.market_open) common.market_open = assetData.market_open;
      if (assetData.market_close) common.market_close = assetData.market_close;
      for (const childKey in assetData) {
        const val = assetData[childKey];
        if (typeof val === "object" && val !== null && val.orderbookId) {
          flat[childKey] = Object.assign({}, common, val);
        }
      }
    }
    return flat;
  }

  // ── Helpers for WS message handling ──────────────────────────────
  _checkTrendBar(cm, candleData) {
    delete candleData.color;
    delete candleData.wickColor;
    delete candleData.borderColor;

    if (!cm.groupingState.sessionTZ) return;
    const { hour } = this.getLocalParts(candleData.time, cm.groupingState.sessionTZ);
    if (hour >= 17) return;

    const barIndex = cm.barGroupMap.get(candleData.time);
    if (!barIndex || barIndex <= 6) return;

    const bodySize = Math.abs(candleData.close - candleData.open);
    const barSize = candleData.high - candleData.low;
    const isBull = candleData.close > candleData.open;
    const cond1 = bodySize >= 0.9 * barSize;
    const cond2 = isBull && bodySize >= 0.75 * barSize && candleData.high === candleData.close;
    const cond3 = !isBull && bodySize >= 0.75 * barSize && candleData.low === candleData.close;

    if (barSize === 0 || !(cond1 || cond2 || cond3)) return;

    const lookback = Math.min(20, barIndex - 1);

    const sortedBars = Array.from(cm.data.values()).sort((a, b) => a.time - b.time);
    let count = 0;
    let maxPrevBodySize = 0;
    for (let i = sortedBars.length - 1; i >= 0; i--) {
      const prevBar = sortedBars[i];
      if (prevBar.time >= candleData.time) continue;
      const prevBodySize = Math.abs(prevBar.close - prevBar.open);
      if (prevBodySize > maxPrevBodySize) maxPrevBodySize = prevBodySize;
      count++;
      if (count === lookback) break;
    }

    if (count === lookback && bodySize > maxPrevBodySize) {
      const isBull = candleData.close > candleData.open;
      candleData.color = isBull ? "#0015ffff" : "#ffee00ff";
      candleData.wickColor = isBull ? "#0dff00ff" : "#ff0000ff";
      candleData.borderColor = isBull ? "#0dff00ff" : "#ff0000ff";
    }
  }

  _applyBarUpdate(cm, candleData) {
    const t = candleData.time;
    if (cm.lastBarTime === null || t >= cm.lastBarTime) {
      cm.data.set(t, candleData);

      this.updateEMA20Incremental(cm, candleData.close, t);
      this.updateHighLowIncremental(cm, candleData);

      if (t > cm.lastBarTime) {
        this.processBarForGrouping(cm, candleData);
        cm.lastBarTime = t;
        this._updateWhitespace(cm);
      }

      this._checkTrendBar(cm, candleData);
      cm.series.candle.update(candleData);
      this._updateVolumeAndRvolIncremental(cm, candleData);
    }
  }

  _applyBarCompleted(cm, candleData) {
    const t = candleData.time;
    if (cm.lastBarTime === null || t >= cm.lastBarTime) {
      cm.data.set(t, candleData);

      this.updateEMA20Incremental(cm, candleData.close, t);
      this.updateHighLowIncremental(cm, candleData);

      if (t > cm.lastBarTime) {
        this.processBarForGrouping(cm, candleData);
        cm.lastBarTime = t;
        this._updateWhitespace(cm);
      }

      this._checkTrendBar(cm, candleData);
      cm.series.candle.update(candleData);
      this._updateVolumeAndRvolIncremental(cm, candleData);
    }
  }

  _applyHistoryCorrection(cm, bars) {
    if (!bars || !bars.length) return;
    let anyChanged = false;
    for (const b of bars) {
      const t = this.isoToLWTime(b.start_time);
      const existing = cm.data.get(t);
      if (existing) {
        if (
          existing.volume !== b.volume ||
          existing.close !== b.close ||
          existing.high !== b.high ||
          existing.low !== b.low ||
          existing.open !== b.open
        ) {
          existing.volume = b.volume;
          existing.open = b.open;
          existing.high = b.high;
          existing.low = b.low;
          existing.close = b.close;
          cm.series.candle.update(existing);
          anyChanged = true;
        }
      } else {
        const candleData = {
          time: t,
          open: b.open,
          high: b.high,
          low: b.low,
          close: b.close,
          volume: b.volume || 0,
        };
        cm.data.set(t, candleData);
        cm.series.candle.update(candleData);
        anyChanged = true;
      }
    }
    if (anyChanged) {
      const sorted = Array.from(cm.data.values()).sort((a, b) => a.time - b.time);
      this.calculateVolumeIndicators(cm, sorted);
      const lastBar = sorted[sorted.length - 1];
      if (lastBar && cm.toolTipElement) {
        const bg = cm.barGroupMap.get(lastBar.time);
        cm.toolTipElement.innerHTML = this.formatBarInfo(lastBar, bg);
      }
    }
  }

  // ── Cumulative Relative Volume (Rel vol) & Volume Calculations ───
  calculateVolumeIndicators(cm, sortedBars) {
    if (!cm.series.volume && !cm.series.rvol) return;

    const tz = cm.groupingState.sessionTZ || "Europe/Stockholm";

    // 1. Group bars by day and calculate cumulative volume for each day
    const dayBarsMap = new Map();
    const dayList = [];

    for (const b of sortedBars) {
      const { ymd, hour, minute } = this.getLocalParts(b.time, tz);
      const hhmm = `${String(hour).padStart(2, "0")}:${String(minute).padStart(2, "0")}`;
      if (!dayBarsMap.has(ymd)) {
        dayBarsMap.set(ymd, []);
        dayList.push(ymd);
      }
      dayBarsMap.get(ymd).push({
        time: b.time,
        hhmm,
        volume: b.volume || 0,
        bar: b,
      });
    }

    const dayCumVolMap = new Map();
    for (const [ymd, bars] of dayBarsMap.entries()) {
      let cum = 0;
      const cumMap = new Map();
      for (const item of bars) {
        cum += item.volume;
        cumMap.set(item.hhmm, cum);
      }
      dayCumVolMap.set(ymd, cumMap);
    }

    cm.dayCumVolMap = dayCumVolMap;
    cm.tradingDays = dayList;

    // 2. Compute Cumulative Relative Volume and Volume series data
    cm.rvolData.clear();

    const volData = [];
    const rvolData = [];

    for (let dayIdx = 0; dayIdx < dayList.length; dayIdx++) {
      const ymd = dayList[dayIdx];
      const bars = dayBarsMap.get(ymd);
      const cumMap = dayCumVolMap.get(ymd);

      // Prior 20 trading days
      const priorDays = dayList.slice(Math.max(0, dayIdx - 20), dayIdx);

      for (const item of bars) {
        const curCum = cumMap.get(item.hhmm) || 0;

        let ratio = 1.0;
        if (priorDays.length > 0) {
          const priorCums = [];
          for (const pd of priorDays) {
            const pdMap = dayCumVolMap.get(pd);
            if (!pdMap) continue;
            if (pdMap.has(item.hhmm)) {
              priorCums.push(pdMap.get(item.hhmm));
            } else {
              let latestCum = 0;
              for (const [tHhmm, val] of pdMap.entries()) {
                if (tHhmm <= item.hhmm) latestCum = val;
                else break;
              }
              if (latestCum > 0) priorCums.push(latestCum);
            }
          }

          if (priorCums.length > 0) {
            const avgPrior = priorCums.reduce((a, b) => a + b, 0) / priorCums.length;
            ratio = avgPrior > 0 ? (curCum / avgPrior) : 1.0;
          }
        }

        ratio = Math.round(ratio * 100) / 100;
        cm.rvolData.set(item.time, ratio);

        // Volume series
        if (cm.series.volume) {
          const isBull = item.bar.close >= item.bar.open;
          volData.push({
            time: item.time,
            value: item.volume,
            color: isBull ? "rgba(38, 166, 154, 0.6)" : "rgba(239, 83, 80, 0.6)",
          });
        }

        // Rel vol series: histbase = 1
        if (cm.series.rvol) {
          const isAbove = ratio > 1.0;
          rvolData.push({
            time: item.time,
            value: ratio,
            color: isAbove ? "rgba(38, 166, 154, 0.75)" : "rgba(239, 83, 80, 0.75)",
          });
        }
      }
    }

    if (cm.series.volume) cm.series.volume.setData(volData);
    if (cm.series.rvol) cm.series.rvol.setData(rvolData);
  }

  _updateVolumeAndRvolIncremental(cm, candleData) {
    if (!cm.series.volume && !cm.series.rvol) return;

    const t = candleData.time;
    const vol = candleData.volume || 0;
    const tz = cm.groupingState.sessionTZ || "Europe/Stockholm";
    const { ymd, hour, minute } = this.getLocalParts(t, tz);
    const hhmm = `${String(hour).padStart(2, "0")}:${String(minute).padStart(2, "0")}`;

    // Calculate today's cumulative volume up to current bar.
    // Summation is order-independent, so iterate the map directly instead of
    // copying + sorting all bars on every tick.
    let todayCum = 0;
    for (const b of cm.data.values()) {
      if (b.time > t) continue;
      if (this.getLocalParts(b.time, tz).ymd !== ymd) continue;
      todayCum += b.time === t ? vol : (b.volume || 0);
    }

    // Update today's cumVolMap
    if (!cm.dayCumVolMap) cm.dayCumVolMap = new Map();
    if (!cm.dayCumVolMap.has(ymd)) cm.dayCumVolMap.set(ymd, new Map());
    cm.dayCumVolMap.get(ymd).set(hhmm, todayCum);

    // Calculate ratio against prior 20 trading days
    let ratio = 1.0;
    if (cm.tradingDays && cm.tradingDays.length > 0) {
      const priorDays = cm.tradingDays.filter((d) => d < ymd).slice(-20);
      if (priorDays.length > 0) {
        const priorCums = [];
        for (const pd of priorDays) {
          const pdMap = cm.dayCumVolMap.get(pd);
          if (!pdMap) continue;
          if (pdMap.has(hhmm)) {
            priorCums.push(pdMap.get(hhmm));
          } else {
            let latestCum = 0;
            for (const [tHhmm, val] of pdMap.entries()) {
              if (tHhmm <= hhmm) latestCum = val;
              else break;
            }
            if (latestCum > 0) priorCums.push(latestCum);
          }
        }
        if (priorCums.length > 0) {
          const avgPrior = priorCums.reduce((a, b) => a + b, 0) / priorCums.length;
          ratio = avgPrior > 0 ? (todayCum / avgPrior) : 1.0;
        }
      }
    }

    ratio = Math.round(ratio * 100) / 100;
    cm.rvolData.set(t, ratio);

    if (cm.series.volume) {
      const isBull = candleData.close >= candleData.open;
      cm.series.volume.update({
        time: t,
        value: vol,
        color: isBull ? "rgba(38, 166, 154, 0.6)" : "rgba(239, 83, 80, 0.6)",
      });
    }

    if (cm.series.rvol) {
      const isAbove = ratio > 1.0;
      cm.series.rvol.update({
        time: t,
        value: ratio,
        color: isAbove ? "rgba(38, 166, 154, 0.75)" : "rgba(239, 83, 80, 0.75)",
      });
    }
  }

  _applyEMAFromMsg(cm, msg) {
    if (msg.emas && msg.emas["20"]) {
      const e = msg.emas["20"];
      if (e && e.value && cm.ema20Data.size === 0) {
        const et = this.isoToLWTime(e.time);
        const ev = parseFloat(e.value);
        cm.ema20Data.set(et, ev);
        cm.lastEMAValue = ev; cm.lastEMATime = et;
        cm.series.ema20.update({ time: et, value: ev });
      }
    }
  }

  _updateWhitespace(cm) {
    if (!cm.series.whitespace || cm.lastBarTime === null) return;
    const whitespaceData = [];
    for (let i = 1; i <= 50; i++) {
      whitespaceData.push({ time: cm.lastBarTime + i * this.INTERVAL_SECONDS });
    }
    cm.series.whitespace.setData(whitespaceData);
  }

  // ── WebSocket ─────────────────────────────────────────────────────
  setupWS() {
    const ws = new WebSocket(`ws://${window.location.host}/ws`);
    ws.onopen = () => { this._log("WS connected"); this.ensureMarketCountdown(this.getStatusChartManager().groupingState); };
    ws.onclose = () => setTimeout(() => this.setupWS(), 1000);
    ws.onmessage = (evt) => {
      try { this.handleWsMessage(JSON.parse(evt.data)); }
      catch (e) { this._error("WS Msg error", e); }
    };
  }

  // ── Abstract (must override) ──────────────────────────────────────
  getStatusChartManager() { throw new Error("getStatusChartManager() not implemented"); }
  async initialize() { throw new Error("initialize() not implemented"); }
  handleWsMessage(msg) { throw new Error("handleWsMessage() not implemented"); }

  // ── Wake Lock ─────────────────────────────────────────────────────
  async requestWakeLock() {
    try {
      if (!('wakeLock' in navigator)) return false;
      // If we already have an active lock, wrap it up
      if (this._wakeLock && this._wakeLock.released === false) return true;

      this._wakeLock = await navigator.wakeLock.request('screen');
      this._log('Screen Wake Lock is active');

      this._wakeLock.addEventListener('release', () => {
        this._log('Screen Wake Lock was released');
        // Re-arm gesture listener when mobile OS drops the lock
        this._armWakeLockGesture();
      });

      return true;
    } catch (err) {
      this._log(`Wake Lock not granted: ${err.name} – ${err.message}`);
      return false;
    }
  }

  _armWakeLockGesture() {
    if (this._hasWakeLockGestureListener) return;

    const onGesture = async () => {
      const success = await this.requestWakeLock();
      if (success) {
        document.removeEventListener('click', onGesture, { capture: true });
        this._hasWakeLockGestureListener = false;
      }
    };

    this._hasWakeLockGestureListener = true;
    // 'click' handles desktop clicks and completed mobile taps safely
    document.addEventListener('click', onGesture, { capture: true });
  }

  setupWakeLock() {
    // 1. Try immediately (works on desktop Chrome without a gesture)
    this.requestWakeLock().then(success => {
      if (!success) this._armWakeLockGesture();
    });

    // 2. Handle tab visibility switching
    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState === 'visible') {
        this.requestWakeLock().then(success => {
          // Mobile will almost always fail here, so we immediately
          // prep the app to steal the very next tap.
          if (!success) this._armWakeLockGesture();
        });
      }
    });
  }

  // ── Entry Point ───────────────────────────────────────────────────
  async run() {
    try {
      if (typeof LightweightCharts === "undefined") {
        this._error("LightweightCharts global not found.");
        document.getElementById("status").textContent = "Chart lib N/A";
        return;
      }
      this.setupWakeLock();
      await this.initialize();
      this.setupWS();
    } catch (e) {
      this._error("Chart init failed:", e);
      document.getElementById("status").textContent = "Chart init failed";
    }
  }
}

// Shared caches for getLocalParts(): one Intl.DateTimeFormat per time zone and
// memoized calendar parts per (timeZone, timestamp).
PACChartApp._dtfCache = new Map();
PACChartApp._localPartsCache = new Map();
PACChartApp.LOCAL_PARTS_CACHE_MAX = 50000;
