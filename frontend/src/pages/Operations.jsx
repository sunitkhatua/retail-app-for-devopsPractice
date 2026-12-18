import React,{useState} from "react";
import {api,useLoad} from "../api.js";
import {Heading,Panel,Metric,Load,Table,Pill,Dialog,OrderForm,ErrorText,canWrite,date,money,num} from "../components.jsx";

const STATUS=["CONFIRMED","PICKING","SHIPPED","DELIVERED","CANCELLED"];
const orderColumns=detail=>[
  {name:"Order",render:r=><button className="order-link" onClick={()=>detail(r.id)}>{r.order_no}</button>},
  {name:"Customer",key:"customer"},{name:"Warehouse",key:"warehouse"},{name:"Status",render:r=><Pill value={r.status}/>},
  {name:"Value",render:r=>money(r.total_minor)},{name:"Created",render:r=>date(r.created_at)}
];
function Trend({rows}){
  const top=Math.ceil(Math.max(1,...rows.map(r=>r.count))/4)*4;
  return <svg role="img" aria-label="Orders per day" viewBox="0 0 560 208">
    {[0,1,2,3,4].map(i=><g key={i}><line x1="32" x2="550" y1={168-i*37} y2={168-i*37} className="axis-line"/><text x="25" y={172-i*37} textAnchor="end">{top*i/4}</text></g>)}
    {rows.map((r,i)=>{const x=70+i*73,height=148*r.count/top;return <g key={r.day}><rect x={x-20} y={168-height} width="40" height={height} className="bar" rx="4"><title>{r.day}: {r.count} orders</title></rect><text x={x} y="191" textAnchor="middle">{new Date(r.day+"T12:00:00Z").toLocaleDateString("en-IN",{weekday:"short",day:"numeric",timeZone:"UTC"})}</text></g>;})}
  </svg>;
}
export function Overview({revision,navigate}){
  const resource=useLoad(async()=>{const [d,i,o]=await Promise.all([api("/api/dashboard"),api("/api/integration/summary"),api("/api/orders?size=6")]);return {d,i,o};},[revision]);
  return <><Heading title="Operations overview" subtitle="Track the retail order lifecycle from upstream ingestion to downstream delivery."><button className="primary" onClick={()=>navigate("upstream")}>+ Upstream order</button></Heading><Load resource={resource}>{({d,i,o})=><>
    <div className="metric-grid"><Metric label="Orders" value={num(d.total)} note="Last seven days" icon="▤"/><Metric label="Order value" value={money(d.order_value)} note="Excludes cancelled orders" icon="₹"/><Metric label="In fulfilment" value={num(d.open_orders)} note="Confirmed + picking" icon="↻"/><Metric label="Low stock" value={num(d.low_stock)} note="At or below reorder level" alert={d.low_stock>0} icon="!"/></div>
    <Panel title="Integration pipeline" subtitle="Live counts from core database"><div className="pipeline"><div><b>Upstream</b><small>Producer outbox</small></div><span>→</span><div><b>Kafka</b><small>Orders topic</small></div><span>→</span><div><b>Core</b><small>{num(i.external_count)} mapped orders</small></div><span>→</span><div><b>Downstream</b><small>{num(i.queue.filter(x=>x.kind==="HTTP_DOWNSTREAM"&&x.status==="SENT").reduce((n,x)=>n+x.count,0))} acknowledgements</small></div></div></Panel>
    <div className="split"><Panel title="Order volume" subtitle="Daily orders received"><div className="chart"><Trend rows={d.trend}/></div></Panel><Panel title="Ingestion & delivery" subtitle="Durable processing state" action={<button onClick={()=>navigate("integration")}>Inspect →</button>}><div className="legend">{i.inbox.map(r=><div className="state-row" key={r.status}><Pill value={r.status}/><b>{num(r.count)}</b></div>)}{i.queue.map(r=><div className="state-row" key={r.kind+r.status}><span>{r.kind==="HTTP_DOWNSTREAM"?"HTTP delivery":"Kafka DLQ"} · <Pill value={r.status}/></span><b>{num(r.count)}</b></div>)}{!i.queue.length&&!i.inbox.length&&<p>No integration traffic yet.</p>}</div></Panel></div>
    <Panel title="Recent orders" action={<button onClick={()=>navigate("orders")}>View all →</button>}><Table rows={o.items} columns={[{name:"Order",key:"order_no"},{name:"Customer",key:"customer"},{name:"Warehouse",key:"warehouse"},{name:"Status",render:r=><Pill value={r.status}/>},{name:"Value",render:r=>money(r.total_minor)}]}/></Panel>
  </>}</Load></>;
}

export function Orders({revision,user,notify,warehouses,products}){
  const [q,setQ]=useState(""),[status,setStatus]=useState(""),[warehouse,setWarehouse]=useState(""),[page,setPage]=useState(1),[create,setCreate]=useState(false),[detail,setDetail]=useState(null);
  const query=new URLSearchParams({page,size:"15"});if(q)query.set("q",q);if(status)query.set("status",status);if(warehouse)query.set("warehouse",warehouse);
  const resource=useLoad(()=>api("/api/orders?"+query),[q,status,warehouse,page,revision]);
  return <><Heading title="Core orders" subtitle="Update the lifecycle of orders ingested from Kafka or created locally.">{canWrite(user)&&<button className="primary" onClick={()=>setCreate(true)}>+ Core order</button>}</Heading>
  <Panel><div className="filters"><input aria-label="Search orders" placeholder="Search customer or order" value={q} onChange={e=>{setQ(e.target.value);setPage(1);}}/><select aria-label="Status" value={status} onChange={e=>{setStatus(e.target.value);setPage(1);}}><option value="">All statuses</option>{STATUS.map(s=><option key={s}>{s}</option>)}</select><select aria-label="Warehouse" value={warehouse} onChange={e=>{setWarehouse(e.target.value);setPage(1);}}><option value="">All warehouses</option>{warehouses.map(w=><option key={w.id} value={w.id}>{w.name}</option>)}</select></div>
  <Load resource={resource}>{data=><><Table columns={orderColumns(setDetail)} rows={data.items}/><div className="pagination"><span>{data.total} orders</span><div><button className="secondary" disabled={page===1} onClick={()=>setPage(x=>x-1)}>Previous</button><button className="secondary" disabled={page*15>=data.total} onClick={()=>setPage(x=>x+1)}>Next</button></div></div></>}</Load></Panel>
  {create&&<OrderForm warehouses={warehouses} products={products} onClose={()=>setCreate(false)} onSave={async payload=>{await api("/api/orders",{method:"POST",body:payload});setQ("");setPage(1);resource.refresh();notify("Core order created; downstream snapshot queued");}}/>}
  {detail&&<OrderDetail id={detail} user={user} onClose={()=>setDetail(null)} changed={()=>resource.refresh()} notify={notify}/>}</>;
}
function OrderDetail({id,user,onClose,changed,notify}){
  const r=useLoad(()=>api("/api/orders/"+encodeURIComponent(id)),[id]);
  const [busy,setBusy]=useState(false),[error,setError]=useState("");
  async function move(target,version){setBusy(true);setError("");try{await api("/api/orders/"+encodeURIComponent(id)+"/status",{method:"PATCH",body:{status:target,version}});r.refresh();changed();notify("Status updated; downstream snapshot queued");}catch(e){setError(e.message);}finally{setBusy(false);}}
  return <Dialog title="Order details" onClose={onClose}><Load resource={r}>{order=><><div className="details-grid">{[["Order",order.order_no],["Customer",order.customer],["Status",order.status],["Version",order.version],["Warehouse",order.warehouse],["Total",money(order.total_minor)]].map(([k,v])=><div key={k}><div className="detail-label">{k}</div><div className="detail-value">{v}</div></div>)}</div><Table rows={order.items} keyBy="product_id" columns={[{name:"Product",key:"name"},{name:"Qty",key:"quantity"},{name:"Price",render:r=>money(r.unit_price_minor)}]}/>{canWrite(user)&&order.allowed_transitions.length>0&&<div className="form-section"><h3>Transition order</h3><div className="heading-actions">{order.allowed_transitions.map(s=><button className={s==="CANCELLED"?"danger-btn":"primary"} key={s} disabled={busy} onClick={()=>move(s,order.version)}>{s}</button>)}</div></div>}<ErrorText value={error}/><h3 className="section-title">Order event history</h3><EventList rows={order.events}/></>}</Load></Dialog>;
}

export function Inventory({revision,user,warehouses,products,notify}){
  const [q,setQ]=useState(""),[warehouse,setWarehouse]=useState(""),[low,setLow]=useState(false),[selected,setSelected]=useState(null);
  const resource=useLoad(()=>api("/api/inventory?"+new URLSearchParams({q,warehouse,low})),[q,warehouse,low,revision]);
  return <><Heading title="Inventory" subtitle="Observe physical stock, reserved balances and available units."/><Panel><div className="filters"><input aria-label="Search stock" placeholder="Search SKU or product" value={q} onChange={e=>setQ(e.target.value)}/><select value={warehouse} aria-label="Warehouse" onChange={e=>setWarehouse(e.target.value)}><option value="">All warehouses</option>{warehouses.map(w=><option key={w.id} value={w.id}>{w.name}</option>)}</select><label><input type="checkbox" checked={low} onChange={e=>setLow(e.target.checked)}/>Low stock only</label></div><Load resource={resource}>{rows=><Table rows={rows} keyBy={r=>r.warehouse_id+r.product_id} columns={[{name:"Product",render:r=><><strong>{r.name}</strong><br/><small>{r.sku}</small></>},{name:"Warehouse",key:"warehouse"},{name:"On hand",key:"on_hand"},{name:"Reserved",key:"reserved"},{name:"Available",key:"available"},{name:"Stock",render:r=><Pill value={r.available===0?"OUT":r.available<=r.reorder_point?"LOW":"HEALTHY"}/>},...(canWrite(user)?[{name:"Action",render:r=><button className="order-link" onClick={()=>setSelected(r)}>Adjust</button>}]:[])]}/>}</Load></Panel>{selected&&<StockDialog row={selected} onClose={()=>setSelected(null)} save={async body=>{await api(`/api/inventory/${encodeURIComponent(selected.warehouse_id)}/${encodeURIComponent(selected.product_id)}/adjust`,{method:"POST",body});resource.refresh();notify("Stock adjustment saved");setSelected(null);}}/>}</>;
}
function StockDialog({row,onClose,save}){
  const [quantity,setQuantity]=useState(""),[reason,setReason]=useState(""),[busy,setBusy]=useState(false),[error,setError]=useState("");
  async function submit(e){e.preventDefault();setBusy(true);try{await save({quantity:Number(quantity),reason});}catch(e){setError(e.message);}finally{setBusy(false);}}
  return <Dialog title="Adjust inventory" onClose={onClose}><p>{row.name} · {row.warehouse}</p><form onSubmit={submit} className="form-section"><label className="form-field">Quantity change<input required type="number" min="-100000" max="100000" value={quantity} onChange={e=>setQuantity(e.target.value)}/></label><label className="form-field">Reason<input required minLength="3" maxLength="200" value={reason} onChange={e=>setReason(e.target.value)}/></label><ErrorText value={error}/><button className="primary" disabled={busy}>Save adjustment</button></form></Dialog>;
}
export function Warehouses({revision,warehouses}){
  const r=useLoad(()=>api("/api/inventory"),[revision]);
  return <><Heading title="Warehouses" subtitle="Stock position across the fulfilment network."/><Load resource={r}>{rows=><div className="warehouse-grid">{warehouses.map(w=>{const stock=rows.filter(r=>r.warehouse_id===w.id);return <article className="panel warehouse-card" key={w.id}><div className="warehouse-icon">⌂</div><h2>{w.name}</h2><p>{w.city}</p><div className="warehouse-stat">Stock locations<b>{stock.length}</b></div><div className="warehouse-stat">Available units<b>{num(stock.reduce((n,r)=>n+r.available,0))}</b></div><div className="warehouse-stat">Low stock<b>{stock.filter(r=>r.available<=r.reorder_point).length}</b></div></article>;})}</div>}</Load></>;
}
function EventList({rows}){
  return <div className="activity">{rows.map((e,i)=><div className="event" key={e.id||i}><span className="event-icon">↻</span><div className="event-info"><b>{e.detail}</b><p>{e.actor||"System"} · {e.event_type}</p></div><span className="event-time">{date(e.created_at)}</span></div>)}</div>;
}
export function Activity({revision}){
  const r=useLoad(()=>api("/api/activity?limit=100"),[revision]);return <><Heading title="Activity log" subtitle="Operational audit history and order lifecycle events."/><Panel title="Recent activity"><Load resource={r}>{rows=><EventList rows={rows}/>}</Load></Panel></>;
}
