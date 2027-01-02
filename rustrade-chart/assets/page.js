'use strict';
(() => {
  const L = window.LightweightCharts;
  const views = JSON.parse(document.getElementById('index').textContent);
  const box = document.getElementById('chart');
  const tip = document.getElementById('tip');
  const picker = document.getElementById('view');
  const figures = document.getElementById('figures');
  const key = document.getElementById('key');
  const dark = window.matchMedia('(prefers-color-scheme: dark)');
  const UP = '#26a69a', DOWN = '#ef5350', FLIP = '#ab47bc', FALL = '#e57373', LINES = ['#2962ff', '#ff9800', '#9c27b0', '#009688', '#795548'];
  const MOST_IN_TIP = 12, REACH = 6, MOST_PLACES = 15, TINT = 0.16, EDGE = 3, LEAST_EDGE = 4;
  let chart = null, asked = 0;

  // The JSON of a view's data.
  const unpack = (number) => {
    const text = atob(document.getElementById(`data-${number}`).textContent);
    const bytes = new Uint8Array(text.length);
    for (let at = 0; at < text.length; at++) bytes[at] = text.charCodeAt(at);
    const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream('deflate'));
    return new Response(stream).text();
  };
  // Differences back to values. A gap stays a gap.
  const read = (column) => {
    let units = 0;
    const one = 10 ** column.s;
    return column.v.map((delta) => (delta === null ? null : (units += delta) / one));
  };
  // How many decimal places to write: `least`, or enough to show four digits of the largest value,
  // but none past the places the values have, except as below.
  const format = (values, least, places = MOST_PLACES) => {
    const largest = values.reduce((most, value) => Math.max(most, Math.abs(value ?? 0)), 0);
    const needed = largest > 0 ? 3 - Math.floor(Math.log10(largest)) : 0;
    let digits = Math.min(Math.max(least, needed), places, MOST_PLACES);
    // The library multiplies the step back up, and writes wrong digits unless that gives exactly 1. At
    // 11 places it does not.
    while ((1 / 10 ** digits) * 10 ** digits !== 1) digits += 1;
    return { type: 'price', precision: digits, minMove: 1 / 10 ** digits };
  };
  const MONEY = 4, PRICE = 8, OTHER = 2;
  // The library reads only rgb() colours, so any other is painted and read back. Null for one the
  // browser does not know, or that means nothing outside a style sheet, such as var() or currentcolor.
  const pen = document.createElement('canvas').getContext('2d', { willReadFrequently: true });
  const rgb = (name) => {
    // A canvas keeps the colour it had when given one it cannot use.
    const taken = ['#000001', '#000002'].some((before) => {
      pen.fillStyle = before;
      pen.fillStyle = name;
      return pen.fillStyle !== before;
    });
    if (!taken || /currentcolor/i.test(name)) return null;
    pen.clearRect(0, 0, 1, 1);
    pen.fillRect(0, 0, 1, 1);
    const [red, green, blue, opacity] = pen.getImageData(0, 0, 1, 1).data;
    return `rgba(${red}, ${green}, ${blue}, ${(opacity / 255).toFixed(3)})`;
  };

  // Draws where the view is in doubt. Behind everything in each pane, a tint where prices or fills may be missing,
  // with a solid edge at its top or its bottom by which the two are told apart. Over everything at the top of the
  // first pane, a diamond for what is of one instant, in a second row for what cannot be read, so that neither
  // kind hides the other. Apart from `draw` for the same reason as `explain`.
  const shade = (chart, doubted, colour) => {
    const scale = chart.timeScale();
    const colours = { prices: colour('--prices'), fills: colour('--fills'), position: colour('--text'), unread: colour('--soft') };
    const paint = (diamonds) => (target) => target.useBitmapCoordinateSpace(({ context, bitmapSize, horizontalPixelRatio: across, verticalPixelRatio: down }) => {
      const half = scale.options().barSpacing / 2;
      for (const { cause, form, s: stretches } of doubted) {
        if ((form === 'diamond') !== diamonds) continue;
        context.fillStyle = colours[cause];
        // Zoomed out, several can be on one pixel. They come in order, so each starts where the last ended.
        let done = -Infinity;
        for (const [from, to] of stretches) {
          // The library places whole slots only.
          const left = scale.logicalToCoordinate(from) - half, right = scale.logicalToCoordinate(to) + half;
          if (diamonds) {
            const middle = Math.round((left + right) / 2 * across), wing = 4 * across, top = (cause === 'unread' ? 14 : 4) * down;
            if (middle <= done || middle < -wing || middle > bitmapSize.width + wing) continue;
            done = middle;
            context.beginPath();
            context.moveTo(middle, top);
            context.lineTo(middle + wing, top + 4 * down);
            context.lineTo(middle, top + 8 * down);
            context.lineTo(middle - wing, top + 4 * down);
            context.fill();
          } else {
            const start = Math.max(Math.round(left * across), done, 0);
            const end = Math.min(Math.max(Math.round(right * across), Math.round(left * across) + Math.ceil(across)), bitmapSize.width);
            if (end <= start) continue;
            done = end;
            context.globalAlpha = TINT;
            context.fillRect(start, 0, end - start, bitmapSize.height);
            context.globalAlpha = 1;
            const edge = Math.round(EDGE * down);
            // Wide enough to see, however short the outage.
            const more = Math.max(0, Math.round((LEAST_EDGE * across - (end - start)) / 2));
            context.fillRect(start - more, form === 'top' ? 0 : bitmapSize.height - edge, end - start + 2 * more, edge);
          }
        }
      }
    });
    const layer = (where, diamonds) => ({ zOrder: () => where, renderer: () => ({ draw: paint(diamonds) }) });
    chart.panes().forEach((pane, number) => {
      const layers = number === 0 ? [layer('bottom', false), layer('top', true)] : [layer('bottom', false)];
      pane.attachPrimitive({ paneViews: () => layers });
    });
  };

  // Tells of the fills nearest to the pointer, and of what is in doubt where it is. Apart from `draw`, so
  // that what the page keeps for it does not hold the view's unpacked data.
  const explain = (chart, bySlot, notes) => {
    const told = { enter: 'enter', exit: 'exit', flip: 'flip', none: 'no change' };
    // The bar with fills nearest to the pointer, if within a few pixels: zoomed out, a bar is thinner than one.
    const filled = [...bySlot.keys()].sort((one, other) => one - other);
    const nearest = (logical, reach) => {
      let from = 0, to = filled.length;
      while (from < to) {
        const middle = (from + to) >> 1;
        if (filled[middle] < logical) from = middle + 1; else to = middle;
      }
      const away = (slot) => (slot === undefined ? Infinity : Math.abs(slot - logical));
      const slot = away(filled[from - 1]) < away(filled[from]) ? filled[from - 1] : filled[from];
      return away(slot) <= reach ? slot : undefined;
    };
    chart.subscribeCrosshairMove((move) => {
      const over = Boolean(move.point) && move.logical !== undefined;
      // Once a move: the library copies all its options each time it is asked for them.
      const reach = over ? Math.max(0.5, REACH / chart.timeScale().options().barSpacing) : 0;
      const here = (over && bySlot.get(nearest(move.logical, reach))) || [];
      const doubts = over ? notes.filter((note) => note.s - reach <= move.logical && move.logical <= note.e + reach) : [];
      tip.hidden = !here.length && !doubts.length;
      if (tip.hidden) return;
      const rows = here.slice(0, MOST_IN_TIP).map((fill) =>
        `${fill.t}  ${fill.b ? 'buy' : 'sell'} ${fill.q} @ ${fill.p}  fee ${fill.f}  ${told[fill.k]}, position ${fill.a}${fill.o ? `  (${fill.o})` : ''}`);
      if (here.length > MOST_IN_TIP) rows.push(`and ${here.length - MOST_IN_TIP} more`);
      rows.push(...doubts.slice(0, MOST_IN_TIP).map((note) => note.t));
      if (doubts.length > MOST_IN_TIP) rows.push(`and ${doubts.length - MOST_IN_TIP} more that may be wrong or missing`);
      tip.textContent = rows.join('\n');
      const area = box.getBoundingClientRect(), higher = move.paneIndex ? chart.panes().slice(0, move.paneIndex) : [];
      const top = area.top + move.point.y + higher.reduce((sum, each) => sum + each.getHeight() + 1, 0);
      tip.style.left = `${Math.max(4, Math.min(area.left + move.point.x + 16, window.innerWidth - tip.offsetWidth - 4))}px`;
      tip.style.top = `${Math.max(4, Math.min(top + 16, window.innerHeight - tip.offsetHeight - 4))}px`;
    });
  };

  const draw = (data, asset) => {
    let clock = 0;
    const times = data.t.map((delta) => (clock += delta) / 1000);
    // Gives `series` the values it has at `slots`. Zoomed out, the library merges a series' points by their number,
    // as if there were one on every bar, so a line of few would lose points far apart on the screen. This has it
    // wait until even the widest gap between two of them is thinner than a pixel. Half of that, since the last
    // points merged can be nearly twice as many as the others. A power of two, since the library merges a series
    // anew only when the zoom passes a doubling.
    const plot = (series, slots, values) => {
      const widest = slots.reduce((most, slot, at) => (at ? Math.max(most, slot - slots[at - 1]) : most), 1);
      series.applyOptions({ conflationThresholdFactor: widest > 1 ? 1 / 2 ** (Math.ceil(Math.log2(widest)) + 1) : 1 });
      series.setData(slots.map((slot, at) => ({ time: times[slot], value: values[at] })));
    };
    // The same, of a value or null for every slot.
    const line = (series, values) => {
      const slots = [...values.keys()].filter((slot) => values[slot] !== null);
      plot(series, slots, slots.map((slot) => values[slot]));
    };
    const style = getComputedStyle(document.body);
    const colour = (name) => style.getPropertyValue(name).trim();
    chart = L.createChart(box, {
      autoSize: true,
      layout: {
        background: { type: 'solid', color: colour('--back') }, textColor: colour('--text'), attributionLogo: true,
        panes: { separatorColor: colour('--line') },
      },
      grid: { vertLines: { color: colour('--line') }, horzLines: { color: colour('--line') } },
      crosshair: { mode: L.CrosshairMode.Normal },
      timeScale: {
        timeVisible: true, secondsVisible: times.some((time) => time % 60 !== 0),
        // Wide enough apart to show, but close enough together to see the whole run.
        minBarSpacing: 0.0001, enableConflation: true, borderColor: colour('--line'),
      },
      rightPriceScale: { borderColor: colour('--line') },
    });
    const plain = { priceLineVisible: false, lastValueVisible: true };
    if (data.w && !data.c) {
      // What is in doubt is placed by slot, and the library numbers only the times some series has. Candles
      // have them all. Without them, one from before the first value would be in none. Before the other
      // series, since a marker keeps the number its time had when it was made.
      chart.addSeries(L.LineSeries, { ...plain, lastValueVisible: false, priceScaleId: '' }, 0).setData(times.map((time) => ({ time })));
    }
    const heights = [];
    let pane = -1;
    const next = (height) => { heights.push(height); return ++pane; };

    let priced = null, prices = null;
    if (data.c || data.x || data.i.some((indicator) => indicator.panel === null)) {
      next(4);
      if (data.c) {
        const [open, high, low, close] = [data.c.o, data.c.h, data.c.l, data.c.c].map(read);
        prices = format(close, PRICE, Math.max(...[data.c.o, data.c.h, data.c.l, data.c.c].map((column) => column.s)));
        priced = chart.addSeries(L.CandlestickSeries, {
          ...plain, upColor: UP, downColor: DOWN, wickUpColor: UP, wickDownColor: DOWN, borderVisible: false, priceFormat: prices,
        }, pane);
        const bars = [];
        close.forEach((end, slot) => {
          // A slot outside the candles stays on the axis, so that its fills can be marked.
          bars.push(end === null ? { time: times[slot] }
            : { time: times[slot], open: end + open[slot], high: end + high[slot], low: end + low[slot], close: end });
        });
        priced.setData(bars);
        if (data.c.v) {
          const volume = chart.addSeries(L.HistogramSeries, {
            ...plain, lastValueVisible: false, priceScaleId: 'volume', priceFormat: { type: 'volume' }, color: '#8a93a055',
          }, pane);
          line(volume, read(data.c.v));
          chart.priceScale('volume', pane).applyOptions({ scaleMargins: { top: 0.85, bottom: 0 } });
          priced.priceScale().applyOptions({ scaleMargins: { top: 0.08, bottom: 0.18 } });
        }
      } else if (data.x) {
        const values = read(data.x);
        prices = format(values, PRICE, data.x.s);
        priced = chart.addSeries(L.LineSeries, { ...plain, color: LINES[0], title: 'Price', priceFormat: prices }, pane);
        line(priced, values);
      }
    }

    const panels = new Map();
    data.i.forEach((indicator, number) => {
      if (indicator.panel !== null && !panels.has(indicator.panel)) panels.set(indicator.panel, next(1.2));
      const over = indicator.panel === null;
      const options = {
        ...plain, lineWidth: 1, title: indicator.name, priceFormat: (over && prices) || format(indicator.v, OTHER),
        color: (indicator.colour !== null && rgb(indicator.colour)) || LINES[(number + 1) % LINES.length],
      };
      let slot = 0;
      plot(chart.addSeries(L.LineSeries, options, over ? 0 : panels.get(indicator.panel)), indicator.s.map((step) => (slot += step)), indicator.v);
    });
    if (data.q) {
      const values = read(data.q);
      line(chart.addSeries(L.HistogramSeries, { ...plain, title: 'Position', color: '#5c85d6', priceFormat: format(values, PRICE, data.q.s) }, next(1)), values);
    }
    if (data.p || data.a) {
      next(1.6);
      const made = (column, options) => {
        const values = read(column);
        line(chart.addSeries(L.LineSeries, { ...plain, ...options, priceFormat: format(values, MONEY, column.s) }, pane), values);
      };
      if (data.a) made(data.a, { lineWidth: 1, color: LINES[1], title: `Total PnL, ${asset}` });
      if (data.p) made(data.p, { lineWidth: 2, color: LINES[0], title: `PnL, ${asset}` });
    }
    if (data.d) {
      // Candles from zero down, since a merged candle keeps its low where a merged line may not.
      const end = read(data.d.e), worst = read(data.d.w);
      const fall = chart.addSeries(L.CandlestickSeries, {
        ...plain, lastValueVisible: false, title: 'Drawdown', upColor: FALL, downColor: FALL, wickUpColor: FALL, wickDownColor: FALL,
        borderVisible: false, priceFormat: format(worst, MONEY, Math.max(data.d.e.s, data.d.w.s)),
      }, next(1));
      const bars = [];
      let deepest = -1;
      worst.forEach((low, slot) => {
        if (low === null) return;
        bars.push({ time: times[slot], open: 0, high: 0, low, close: end[slot] });
        if (low < 0 && (deepest < 0 || low < worst[deepest])) deepest = slot;
      });
      fall.setData(bars);
      if (deepest >= 0) {
        L.createSeriesMarkers(fall, [{ time: times[deepest], position: 'belowBar', shape: 'arrowUp', color: FALL, text: 'worst' }]);
      }
    }
    chart.panes().forEach((each, number) => each.setStretchFactor(heights[number]));

    // Fills of one kind on one bar share a marker, with their count.
    const bySlot = new Map(), marks = new Map();
    for (const fill of data.f) {
      if (!bySlot.has(fill.s)) bySlot.set(fill.s, []);
      bySlot.get(fill.s).push(fill);
      const key = `${fill.s} ${fill.b} ${fill.k}`;
      const mark = marks.get(key) ?? { count: 0, fill };
      mark.count += 1;
      marks.set(key, mark);
    }
    if (priced && marks.size) {
      const shown = [...marks.values()].sort((one, other) => one.fill.s - other.fill.s);
      const mark = (series, some) => some.length && L.createSeriesMarkers(series, some.map(({ count, fill }) => ({
        time: times[fill.s], position: fill.b ? 'belowBar' : 'aboveBar',
        shape: fill.k === 'exit' ? 'circle' : fill.k === 'none' ? 'square' : fill.b ? 'arrowUp' : 'arrowDown',
        color: fill.k === 'flip' ? FLIP : fill.b ? UP : DOWN,
        text: count > 1 ? `×${count}` : '',
      })));
      const bare = (slot) => Boolean(data.c) && data.c.c.v[slot] === null;
      mark(priced, shown.filter(({ fill }) => !bare(fill.s)));
      // A marker moves to its series' nearest bar when it has none of its own. So fills outside the
      // candles go on a series of their own, at the price of the last of them.
      const outside = [...bySlot].filter(([slot]) => bare(slot)).sort(([one], [other]) => one - other);
      if (outside.length) {
        const points = chart.addSeries(L.LineSeries, {
          ...plain, lastValueVisible: false, lineVisible: false, pointMarkersVisible: true, color: colour('--soft'),
          priceFormat: prices,
        }, 0);
        plot(points, outside.map(([slot]) => slot), outside.map(([, fills]) => Number(fills.at(-1).p)));
        mark(points, shown.filter(({ fill }) => bare(fill.s)));
      }
    }

    if (data.w) shade(chart, data.w.k, colour);
    key.replaceChildren(...(data.w ? data.w.k : []).map(({ name, cause, form }) => {
      const item = document.createElement('li');
      item.className = `${cause} ${form}`;
      item.textContent = name;
      return item;
    }));
    explain(chart, bySlot, data.w ? data.w.n : []);
    chart.timeScale().fitContent();
  };

  const show = async (number) => {
    const mine = ++asked;
    tip.hidden = true;
    if (chart) { chart.remove(); chart = null; }
    box.textContent = '';
    key.replaceChildren();
    figures.replaceChildren(...views[number].figures.map(([name, value]) => {
      const row = document.createElement('div'), term = document.createElement('dt'), said = document.createElement('dd');
      term.textContent = name;
      said.textContent = value;
      row.append(term, said);
      return row;
    }));
    try {
      const text = await unpack(number);
      // Unless another view was picked while this one unpacked.
      if (mine === asked) draw(JSON.parse(text), views[number].asset);
    } catch (error) {
      if (mine === asked) box.textContent = `This view could not be drawn: ${error}`;
      throw error;
    }
  };

  views.forEach((view, number) => picker.add(new Option(view.name, String(number))));
  picker.addEventListener('change', () => show(Number(picker.value)));
  dark.addEventListener('change', () => show(Number(picker.value)));
  show(0);
})();
