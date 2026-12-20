(() => {
  "use strict";
  const get = id => document.getElementById(id);
  const db = JSON.parse(get("report-data").textContent);
  const money = new Intl.NumberFormat("en-US", {style: "currency", currency: "USD"});
  const currency = cents => money.format(cents / 100);
  const integer = value => value.toLocaleString("en-US");
  const ratio = (n, d) => d ? (n * 100 / d).toFixed(1) + "%" : "—";
  const months = ["January", "February", "March", "April", "May", "June",
                  "July", "August", "September", "October", "November", "December"];
  const channels = {in_store: "In store", pickup: "Pickup", delivery: "Delivery"};
  const palette = {in_store: "var(--blue)", pickup: "var(--teal)", delivery: "var(--gold)"};
  let month = 0;
  let rankByUnits = false;

  function el(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (className) node.className = className;
    return node;
  }
  function sum(rows, key) {
    return rows.reduce((total, row) => total + row[key], 0);
  }
  function group(rows, key) {
    const map = new Map();
    for (const row of rows) {
      if (!map.has(row[key])) map.set(row[key], []);
      map.get(row[key]).push(row);
    }
    return map;
  }
  function metrics(rows) {
    const sales = sum(rows, "sales"), profit = sum(rows, "profit");
    const orders = sum(rows, "orders"), units = sum(rows, "units");
    const entries = [
      ["Net sales", currency(sales), "After discounts"],
      ["Gross profit", currency(profit), ratio(profit, sales) + " margin"],
      ["Orders", integer(orders), "Completed baskets"],
      ["Average basket", orders ? currency(sales / orders) : "—", "Sales per order"],
      ["Units sold", integer(units), orders ? (units / orders).toFixed(2) + " per basket" : "No orders"]
    ];
    get("metrics").replaceChildren(...entries.map(([label, value, note]) => {
      const block = el("div", undefined, "metric");
      block.append(el("span", label), el("b", value), el("small", note));
      return block;
    }));
  }
  function trend(rows) {
    const byMonth = group(rows, "month");
    const values = months.map((_, i) => sum(byMonth.get(i + 1) || [], "sales"));
    const peak = Math.max(...values);
    const interval = Math.pow(10, Math.floor(Math.log10(peak / 4 || 1)));
    const step = [1, 1.5, 2, 2.5, 3, 3.5, 4, 5, 6, 8, 10].map(n => n * interval)
      .find(n => n * 4 >= peak) || interval * 10;
    const axis = el("div", undefined, "grid");
    const bars = el("div", undefined, "bars");
    for (let i = 0; i <= 4; i++) {
      const tick = el("span"), dollars = i * step / 100;
      tick.style.bottom = i * 25 + "%";
      tick.append(el("i", "$" + (dollars >= 1000 ? +(dollars / 1000).toFixed(2) + "k" : dollars)));
      axis.append(tick);
    }
    values.forEach((v, i) => {
      const bar = el("button", undefined, "month");
      const selected = i + 1 === month;
      bar.setAttribute("aria-pressed", selected);
      bar.setAttribute("aria-label", months[i] + ", " + currency(v));
      const fill = el("span", undefined, "bar-fill" + (!month && v === peak ? " peak" : ""));
      const height = v / (4 * step) * 100;
      fill.style.height = height + "%";
      const bubble = el("span", currency(v), "bubble");
      bubble.style.bottom = "calc(" + height + "% + 5px)";
      bar.append(fill, el("span", months[i].slice(0, 3), "tick"), bubble);
      bar.addEventListener("click", () => {
        month = selected ? 0 : i + 1;
        draw();
        get("chart").querySelectorAll("button")[i].focus({preventScroll: true});
      });
      bars.append(bar);
    });
    get("chart").replaceChildren(axis, bars);
    get("reset-month").disabled = !month;
    get("reset-month").textContent = month ? "Show full year" : "Full year";
    const detail = month ? month - 1 : values.indexOf(peak);
    get("trend-hint").replaceChildren(
      el("strong", months[detail] + " · " + currency(values[detail])),
      document.createTextNode(month ? "  /  Selected trading month" : "  /  Peak month · Select any bar to explore")
    );
  }
  function channelMix(rows) {
    const total = sum(rows, "sales");
    const stack = el("div", undefined, "stack");
    const chart = get("mix-chart");
    chart.replaceChildren(stack);
    get("mix-period").textContent = month ? months[month-1] : "Full year";
    for (const [id, label] of Object.entries(channels)) {
      const sales = sum(rows.filter(r => r.channel === id), "sales");
      const bar = el("div"), dot = el("i");
      bar.style.flex = String(sales) + " 1 0";
      bar.style.background = dot.style.background = palette[id];
      if (sales) stack.append(bar);
      const line = el("div", undefined, "mix-label"), name = el("span");
      name.append(dot, document.createTextNode(label));
      line.append(name, el("b", currency(sales)), el("small", ratio(sales, total)));
      chart.append(line);
    }
    get("mix-note").textContent = get("channel").value ?
      "All channels shown for comparison." : "Share of net sales for the selected period.";
  }
  function categories(rows) {
    const amounts = new Map();
    for (const row of rows) {
      for (const [name, values] of Object.entries(row.categories)) {
        amounts.set(name, (amounts.get(name) || 0) + values[rankByUnits ? 1 : 0]);
      }
    }
    const sorted = [...amounts].sort((a,b) => b[1] - a[1]);
    const max = sorted.length ? sorted[0][1] : 1;
    const container = get("categories");
    container.replaceChildren();
    for (const [name, value] of sorted) {
      const row = el("div", undefined, "category"), track = el("div", undefined, "track");
      const fill = el("div");
      fill.style.width = (value * 100 / (max || 1)) + "%";
      track.append(fill);
      row.append(el("span", name), track, el("span", rankByUnits ? integer(value) : currency(value)));
      container.append(row);
    }
    if (!sorted.length) container.append(el("p", "No completed orders in this period."));
    get("by-units").setAttribute("aria-pressed", rankByUnits);
    get("by-sales").setAttribute("aria-pressed", !rankByUnits);
  }
  function tableRow(...cells) {
    const tr = el("tr");
    tr.append(...cells.map(value => el("td", value)));
    return tr;
  }
  function stores(rows) {
    const list = [...group(rows, "store")].map(([id, lines]) => ({
      ...db.stores[id], orders: sum(lines,"orders"), sales: sum(lines,"sales"), profit: sum(lines,"profit")
    })).sort((a,b) => b.sales-a.sales).slice(0,6);
    get("stores").replaceChildren(...list.map(s => tableRow(
      s.city + ", " + s.state, integer(s.orders), currency(s.sales), ratio(s.profit, s.sales)
    )));
  }
  function draw() {
    const year = +get("year").value, region = get("region").value, channel = get("channel").value;
    const base = db.rows.filter(r => r.year === year && (!region || db.stores[r.store].region === region));
    const period = base.filter(r => !month || r.month === month);
    const selected = r => !channel || r.channel === channel;
    const rows = period.filter(selected);
    const n = group(rows, "store").size;
    get("scope").textContent = [
      month ? months[month-1] + " " + year : "Full year " + year,
      n + (n === 1 ? " store" : " stores"), channels[channel] || "All channels", "USD"
    ].join(" · ");
    metrics(rows);
    trend(base.filter(selected));
    channelMix(period);
    categories(rows);
    stores(rows);
  }
  function pipeline() {
    const bronzeRows = Object.values(db.counts.bronze).reduce((a,b) => a+b, 0);
    const totalOrders = Object.values(db.orders).reduce((a,b) => a+b, 0);
    const entries = [
      ["Bronze", integer(bronzeRows) + " rows", "Spark merges five retail tables and refreshes two CSV lookups in Delta Lake."],
      ["History", db.counts.snapshot + " snapshots", "dbt records new customer and product versions when their source timestamps advance."],
      ["Silver & Gold", db.counts.run + " models", "Seven cleaned tables feed four dimensions, a sales fact and one BI table."],
      ["Quality", db.counts.test + " tests passed", integer(db.counts.lines) + " lines reconciled across Bronze, the sales fact and the BI table."]
    ];
    entries.forEach(([name, value, note], i) => {
      const stage = el("div", undefined, "panel stage"), heading = el("div", undefined, "stage-head");
      heading.append(el("b", "0" + (i+1)), el("span", name));
      stage.append(heading,el("h2", value),el("p", note));
      get("stages").append(stage);
    });
    for (const [source, size] of Object.entries(db.counts.bronze)) {
      get("source-tables").append(tableRow(source, integer(size)));
    }
    for (const [status, count] of Object.entries(db.orders)) {
      get("statuses").append(tableRow(status.charAt(0).toUpperCase() + status.slice(1), integer(count),
        status === "completed" ? currency(sum(db.rows, "sales")) : "$0.00"));
    }
    get("statuses").append(tableRow("Total", integer(totalOrders), currency(sum(db.rows, "sales"))));
  }
  for (const year of [...new Set(db.rows.map(row => row.year))].sort((a,b) => b-a)) {
    get("year").add(new Option(String(year), year));
  }
  for (const region of [...new Set(Object.values(db.stores).map(store => store.region))].sort()) {
    get("region").add(new Option(region, region));
  }
  for (const [id, label] of Object.entries(channels)) get("channel").add(new Option(label,id));
  for (const filter of ["year","region","channel"]) get(filter).addEventListener("change", draw);
  for (const tab of ["sales","pipeline"]) {
    get(tab + "-nav").addEventListener("click", () => {
      for (const name of ["sales","pipeline"]) {
        get(name).hidden = name !== tab;
        get(name + "-nav").setAttribute("aria-pressed", name === tab);
      }
    });
  }
  get("reset-month").addEventListener("click", () => {month=0;draw()});
  get("by-units").addEventListener("click", () => {rankByUnits=true;draw()});
  get("by-sales").addEventListener("click", () => {rankByUnits=false;draw()});
  pipeline();
  draw();
})();
