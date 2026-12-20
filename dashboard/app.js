(() => {
  "use strict";
  const get = id => document.getElementById(id);
  const db = JSON.parse(get("report-data").textContent);
  const money = new Intl.NumberFormat("en-US", {style: "currency", currency: "USD"});
  const compact = new Intl.NumberFormat("en-US", {notation:"compact", maximumFractionDigits:2});
  const currency = cents => money.format(cents / 100);
  const integer = value => value == null ? "—" : value.toLocaleString("en-US");
  const percent = (n,d) => d ? (n*100/d).toFixed(1) + "%" : "—";
  const duration = ms => ms == null ? "—" : (ms/1000).toFixed(2) + "s";
  const months = ["January","February","March","April","May","June",
    "July","August","September","October","November","December"];
  const channels = {in_store:"In store",pickup:"Pickup",delivery:"Delivery"};
  const colors = ["var(--blue)", "var(--teal)", "var(--gold)"];
  const views = {sales:"Sales overview", profit:"Profitability", pipeline:"Pipeline health"};
  const portable = ["example","csv"].includes(db.origin);
  const synthetic = ["sample","example"].includes(db.origin);
  const sum = (rows,key) => rows.reduce((n,r) => n+r[key],0);
  const nameOf = id => db.stores[id].city + ", " + db.stores[id].state + " · " + id;
  let view = "sales", month = 0, byUnits = false, selection = [];

  function el(tag,text,css) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (css) node.className = css;
    return node;
  }

  function tr(label,...values) {
    const row = el("tr"), key = el("th",label);
    key.scope = "row";
    row.append(key,...values.map(v => el("td",v,String(v).startsWith("-") ? "loss" : "")));
    return row;
  }

  function group(rows,field) {
    const result = new Map();
    for (const r of rows) {
      if (!result.has(r[field])) result.set(r[field],[]);
      result.get(r[field]).push(r);
    }
    return result;
  }

  function metrics(rows) {
    const sales = sum(rows,"sales"), profit = sum(rows,"profit");
    const orders = sum(rows,"orders"), units = sum(rows,"units");
    const entries = view === "profit" ? [
      ["Gross profit", currency(profit), "Before expenses"],
      ["Gross margin", percent(profit,sales), "Profit ÷ sales"],
      ["Merchandise cost", currency(sales-profit), "At checkout"],
      ["Profit per order", orders ? currency(profit/orders) : "—", "Completed baskets"],
      ["Profit per unit", units ? currency(profit/units) : "—", "Units sold"]
    ] : [
      ["Net sales",currency(sales),"After discounts"],
      ["Gross profit",currency(profit),percent(profit,sales)+" margin"],
      ["Orders",integer(orders),"Completed baskets"],
      ["Average basket",orders ? currency(sales/orders) : "—","Sales per order"],
      ["Units sold",integer(units),orders ? (units/orders).toFixed(2)+" per basket" : "No orders"]
    ];
    get("metrics").replaceChildren(...entries.map(([label,value,note]) => {
      const tile = el("div",undefined,"metric");
      tile.append(el("span",label),el("b",value,value.startsWith("-") ? "loss" : ""),el("small",note));
      return tile;
    }));
  }

  function trend(rows) {
    const field = view === "profit" ? "profit" : "sales";
    get("trend-title").textContent = view === "profit" ? "Monthly gross profit" : "Monthly net sales";
    const series = group(rows,"month");
    const values = months.map((_,i) => sum(series.get(i+1)||[],field));
    const active = [...series.keys()].sort((a,b)=>a-b);
    const peak = active.length ? Math.max(...active.map(i => values[i-1])) : 0;
    const high = Math.max(0,...values), low = Math.min(0,...values);
    const range = high-low || 100;
    const scale = 10 ** Math.floor(Math.log10(range/4));
    const step = Math.max(1,[1,1.5,2,2.5,3,3.5,4,5,6,8,10].map(n=>n*scale).find(n=>n*4>=range) || range);
    const top = Math.ceil((high || (low ? 0 : 100))/step), bottom = Math.floor(low/step);
    const span = top-bottom, zero = -bottom/span*100;
    const axis = el("div",undefined,"grid"), bars = el("div",undefined,"bars");
    axis.setAttribute("aria-hidden","true");
    for (let i=bottom; i<=top; i++) {
      const tick = el("span",undefined,i===0 ? "zero" : "");
      tick.style.bottom = (i-bottom)/span*100+"%";
      tick.append(el("i",(i<0?"−":"")+"$"+compact.format(Math.abs(i*step)/100)));
      axis.append(tick);
    }
    values.forEach((v,i) => {
      const selected = i+1===month;
      const button = el("button",undefined,"month");
      button.setAttribute("aria-pressed",selected);
      button.setAttribute("aria-label",months[i]+", "+currency(v)+(series.has(i+1)?"":", no completed orders"));
      const fill = el("span",undefined,"bar-fill");
      fill.classList.toggle("peak",!month && v===peak);
      fill.classList.toggle("negative",v<0);
      const height = Math.abs(v)*100/(span*step);
      fill.style.height = height+"%";
      fill.style.bottom = (v<0 ? zero-height : zero)+"%";
      const bubble = el("span",currency(v),"bubble");
      bubble.style.bottom = "calc("+Math.min(92,zero+(v>0?height:0))+"% + 4px)";
      button.append(fill,el("span",months[i].slice(0,3),"tick"),bubble);
      button.addEventListener("click",() => {
        month = selected ? 0 : i+1;
        draw();
        get("chart").querySelectorAll("button")[i].focus({preventScroll:true});
      });
      bars.append(button);
    });
    get("chart").replaceChildren(axis,bars);
    get("reset-month").disabled = !month;
    get("reset-month").textContent = month ? "Show full year" : "Full year";
    const index = month || active.find(i => values[i-1]===peak);
    get("trend-hint").replaceChildren(
      el("strong",index ? months[index-1]+" · "+currency(values[index-1]) : "No completed orders"),
      document.createTextNode(month ? "   /   Selected month" : "   /   Select any month to filter")
    );
  }

  function mix(rows) {
    const sales = sum(rows,"sales"), profit = sum(rows,"profit");
    const chart = get("mix-chart"), stack = el("div",undefined,"stack");
    chart.replaceChildren(stack);
    get("mix-period").textContent = month ? months[month-1] : "Full year";
    const analysis = view==="profit";
    get("mix-title").textContent = analysis ? "Cost and profit" : "Sales by channel";
    const items = analysis ? [["Cost",sales-profit],["Profit",profit],["Net sales",sales]] :
      Object.entries(channels).map(([id,label])=>[label,sum(rows.filter(r=>r.channel===id),"sales")]);
    items.forEach(([label,value],index) => {
      const shade = value<0 ? "var(--loss)" : colors[index];
      const bar = el("div"), dot = el("i");
      bar.style.flex = Math.max(0,value) + " 1 0";
      dot.style.background = bar.style.background = shade;
      if (value>0 && (!analysis || (index<2 && profit>=0))) stack.append(bar);
      const line = el("div",undefined,"mix-label"), text = el("span");
      text.append(dot,document.createTextNode(label));
      line.append(text,el("b",currency(value),value<0?"loss":""),el("small",percent(value,sales)));
      chart.append(line);
    });
    get("mix-note").textContent = analysis ?
      (profit<0 ? "Costs exceed net sales for this selection." : "Cost and gross profit as a share of sales.") :
      (get("channel").value ? "All channels shown for comparison." : "Share of net sales for this period.");
  }

  function categories(rows) {
    const totals = new Map();
    for (const row of rows) {
      for (const [name,d] of Object.entries(row.categories)) {
        const existing = totals.get(name) || [0,0,0];
        totals.set(name,existing.map((v,i)=>v+d[i]));
      }
    }
    const col = byUnits ? 1 : 0;
    const list = [...totals].sort((a,b) => b[1][col]-a[1][col]);
    const max = list[0]?.[1][col] || 1;
    get("categories").replaceChildren(...list.map(([name,d])=>{
      const row = el("div",undefined,"category"), track = el("div",undefined,"track"), fill = el("div");
      fill.style.width = d[col]/max*100+"%";
      track.append(fill);
      row.append(el("span",name),track,el("span",byUnits ? integer(d[1]) : currency(d[0])));
      return row;
    }));
    get("by-units").setAttribute("aria-pressed",byUnits);
    get("by-sales").setAttribute("aria-pressed",!byUnits);
    get("category-profit").replaceChildren(...list.sort((a,b)=>b[1][2]-a[1][2]).map(([name,d])=>
      tr(name,currency(d[0]),currency(d[2]),percent(d[2],d[0]))));
  }

  function stores(rows) {
    const list = [...group(rows,"store")].map(([id,lines]) => ({
      id,orders:sum(lines,"orders"),sales:sum(lines,"sales"),profit:sum(lines,"profit")
    }));
    get("stores").replaceChildren(...list.sort((a,b)=>b.sales-a.sales).slice(0,6).map(s=>
      tr(nameOf(s.id),integer(s.orders),currency(s.sales),percent(s.profit,s.sales))));
    get("store-profit").replaceChildren(...list.sort((a,b)=>b.profit-a.profit).map(s=>
      tr(nameOf(s.id),currency(s.sales-s.profit),currency(s.profit),percent(s.profit,s.sales))));
  }

  function draw() {
    for (const key of Object.keys(views)) {
      get(key).hidden = key!==view;
      get(key+"-nav").setAttribute("aria-pressed",key===view);
    }
    get("title").textContent = views[view];
    document.title = get("brand").textContent+" · "+views[view];
    for (const id of ["controls","metrics","compare"]) get(id).hidden = view==="pipeline";
    get("health-flag").hidden = view!=="pipeline";
    get("empty").hidden = true;
    if (view==="pipeline") {
      get("scope").textContent = "All dates and stores · Checked "+new Date(db.health.checked_at).toISOString().slice(0,16).replace("T"," ")+" UTC";
      return;
    }
    const year = +get("year").value, region = get("region").value;
    const channel = get("channel").value, store = get("store").value;
    const base = db.rows.filter(r=>r.year===year && (!store||String(r.store)===store)
      && (!region||db.stores[r.store].region===region));
    const period = base.filter(r=>!month || r.month===month);
    const selected = r=>!channel||r.channel===channel;
    selection = period.filter(selected);
    const n = group(selection,"store").size;
    get("scope").textContent = [(month?months[month-1]:"Full year")+" "+year,
      n+(n===1?" store":" stores"),channels[channel]||"All channels","USD"].join(" · ");
    get("empty").hidden = !!selection.length;
    get("export").disabled = !selection.length;
    metrics(selection);
    trend(base.filter(selected));
    mix(view==="profit" ? selection : period);
    categories(selection);
    stores(selection);
  }

  function health() {
    const counts=db.counts, run=db.health, time=run.dbt_ms;
    const n = Object.values(counts.bronze).reduce((a,b)=>a+b,0);
    const orders = Object.values(db.orders).reduce((a,b)=>a+b,0);
    const good = orders===counts.bronze.orders && counts.lines===counts.bronze.order_items &&
      db.orders.completed===sum(db.rows,"orders") && counts.test>0;
    get("health-flag").textContent = good ? "Reconciled" : "Review required";
    if (!good) get("health-flag").className = "alert";
    const stages = [
      ["Bronze",integer(n)+" rows",portable?"Typed CSV inputs":"Spark and Delta Lake"],
      ["History",counts.snapshot+" snapshots","Customer and product · "+duration(time.snapshot)],
      ["Silver & Gold",counts.run+" models","Transformations · "+duration(time.run)],
      ["Quality",counts.test+" tests passed","dbt test · "+duration(time.test)]
    ];
    get("stages").replaceChildren(...stages.map(([label,value,note],i)=>{
      const box = el("div",undefined,"panel stage");
      box.append(el("span","0"+(i+1)+"   /   "+label),el("h2",value),el("p",note));
      return box;
    }));
    get("ingestion").textContent = portable?"CSV to DuckDB":"Delta Lake";
    get("ledger").textContent = integer(counts.lines)+" lines";
    for (const [name,total] of Object.entries(counts.bronze)) {
      const m=run.tables[name]||{};
      get("source-tables").append(tr(name,integer(total),integer(m.read),integer(m.written),duration(m.ms)));
    }
    for (const [status,count] of Object.entries(db.orders)) {
      get("statuses").append(tr(status.charAt(0).toUpperCase()+status.slice(1),
        integer(count),currency(status==="completed"?sum(db.rows,"sales"):0)));
    }
    get("statuses").append(tr("Total",integer(orders),currency(sum(db.rows,"sales"))));
    get("quality-note").textContent = good ?
      "All "+integer(counts.lines)+" lines matched. Net sales, gross profit and units reconcile across the fact and BI tables." :
      "Counts do not match the report. Check the source and rerun validation.";
  }

  function storeOptions() {
    const region=get("region").value;
    get("store").replaceChildren(new Option("All stores",""));
    for (const id of Object.keys(db.stores).filter(i=>!region||db.stores[i].region===region)
      .sort((a,b)=>nameOf(a).localeCompare(nameOf(b)))) get("store").add(new Option(nameOf(id),id));
  }

  function csvCell(value) {
    if (typeof value==="number") return String(value);
    const text = String(value);
    // Quote every text cell and neutralize spreadsheet formulas in external labels.
    const safe = /^[\s\u0000-\u001f]*[=+@-]/.test(text) ? "'"+text : text;
    return '"'+safe.replaceAll('"','""')+'"';
  }

  function exportCsv() {
    const lines = [["year","month","store_id","city","state","region","channel","orders",
      "net_sales_usd","cost_usd","gross_profit_usd","units"].join(",")];
    for (const r of selection) {
      const s=db.stores[r.store];
      lines.push([r.year,r.month,r.store,s.city,s.state,s.region,r.channel,r.orders,
        r.sales/100,(r.sales-r.profit)/100,r.profit/100,r.units].map(csvCell).join(","));
    }
    const url = URL.createObjectURL(new Blob([lines.join("\r\n")+"\r\n"],{type:"text/csv;charset=utf-8"}));
    const a=el("a");
    a.href=url;
    a.download="retail-"+get("year").value+(month?"-"+String(month).padStart(2,"0"):"")+".csv";
    a.click();
    setTimeout(()=>URL.revokeObjectURL(url),1000);
  }

  get("brand").textContent=db.title;
  get("source-note").textContent = synthetic ? "Synthetic sample" : "Offline report";
  get("source").textContent = (synthetic?"Synthetic example":"Local dataset")+
    " · Independent project, unaffiliated with Walmart · USD";
  for (const year of [...new Set(db.rows.map(r=>r.year))].sort((a,b)=>b-a)) {
    get("year").add(new Option(String(year),year));
  }
  for (const region of [...new Set(Object.values(db.stores).map(s=>s.region))].sort()) {
    get("region").add(new Option(region,region));
  }
  for (const [id,label] of Object.entries(channels)) get("channel").add(new Option(label,id));
  storeOptions();
  for (const id of ["year","region","channel","store"]) {
    get(id).addEventListener("change",()=>{if (id==="region") storeOptions(); draw();});
  }
  for (const id of Object.keys(views)) get(id+"-nav").addEventListener("click",()=>{view=id;draw();});
  get("reset-month").addEventListener("click",()=>{month=0;draw();});
  get("by-units").addEventListener("click",()=>{byUnits=true;draw();});
  get("by-sales").addEventListener("click",()=>{byUnits=false;draw();});
  get("clear").addEventListener("click",()=>{
    for (const id of ["year","region","channel"]) get(id).selectedIndex=0;
    month=0;
    byUnits=false;
    storeOptions();
    draw();
  });
  get("export").addEventListener("click",exportCsv);
  health();
  draw();
})();
