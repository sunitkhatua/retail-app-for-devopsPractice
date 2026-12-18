import React,{useEffect,useRef,useState} from "react";

export const money=n=>new Intl.NumberFormat("en-IN",{style:"currency",currency:"INR",maximumFractionDigits:2}).format(Number(n)/100);
export const num=n=>new Intl.NumberFormat("en-IN").format(Number(n||0));
export const date=s=>s?new Date(s).toLocaleString("en-IN",{day:"numeric",month:"short",hour:"2-digit",minute:"2-digit"}):"—";
export const canWrite=user=>["admin","operator"].includes(user?.role);
export function Pill({value}){
  const kind=String(value||"UNKNOWN").toLowerCase().replaceAll("_","-");
  return <span className={`pill ${kind}`}>{String(value||"Unknown").replaceAll("_"," ")}</span>;
}
export function Heading({title,subtitle,children}) {
  return <div className="page-heading"><div><h1>{title}</h1><p>{subtitle}</p></div><div className="heading-actions">{children}</div></div>;
}
export function Panel({title,subtitle,action,children}){
  return <article className="panel">{title&&<div className="panel-head"><div><h2>{title}</h2>{subtitle&&<p>{subtitle}</p>}</div>{action}</div>}{children}</article>;
}
export function Metric({label,value,note,icon="▦",alert=false}){
  return <article className="metric"><div className="metric-top">{label}<span className="metric-icon" aria-hidden="true">{icon}</span></div><div className="metric-value">{value}</div><div className={`metric-note ${alert?"alert":""}`}>{note}</div></article>;
}
export function Load({resource,children}){
  if(resource.error)return <div className="error-panel" role="alert"><p>{resource.error}</p><button className="secondary" onClick={resource.refresh}>Try again</button></div>;
  if(resource.loading&&!resource.data)return <div className="loading">Loading operations data…</div>;
  return <>{resource.loading&&<div className="refresh-line" role="status">Refreshing…</div>}{resource.data&&children(resource.data)}</>;
}
export function Table({columns,rows,keyBy="id",empty="No matching records."}){
  if(!rows.length)return <div className="empty">{empty}</div>;
  return <div className="table-scroll"><table className="data-table"><thead><tr>{columns.map(c=><th key={c.name}>{c.name}</th>)}</tr></thead><tbody>{rows.map((row,i)=><tr key={typeof keyBy==="function"?keyBy(row):row[keyBy]??i}>{columns.map(c=><td key={c.name}>{c.render?c.render(row):row[c.key]??"—"}</td>)}</tr>)}</tbody></table></div>;
}
export function Dialog({title,onClose,children}){
  const ref=useRef(null);
  useEffect(()=>{const el=ref.current;el.showModal();return()=>{if(el.open)el.close();}},[]);
  return <dialog ref={ref} onCancel={e=>{e.preventDefault();onClose();}} aria-label={title}><header className="dialog-head"><h2>{title}</h2><button className="icon-btn" aria-label="Close dialog" onClick={onClose}>×</button></header><div className="dialog-body">{children}</div></dialog>;
}
export function ErrorText({value}){return value?<p className="error" role="alert">{value}</p>:null;}

export function OrderForm({warehouses,products,upstream,onSave,onClose}){
  const [customer,setCustomer]=useState(""),[warehouse,setWarehouse]=useState(""),[channel,setChannel]=useState("Online");
  const [external,setExternal]=useState(()=>`WEB-${Date.now()}`);
  const [items,setItems]=useState([{key:globalThis.crypto?.randomUUID?.()||Math.random().toString(36).slice(2),product_id:"",quantity:1}]);
  const [busy,setBusy]=useState(false),[err,setErr]=useState("");
  const price=items.reduce((n,i)=>n+(products.find(p=>p.id===i.product_id)?.price_minor||0)*Number(i.quantity),0);
  const edit=(key,value)=>setItems(old=>old.map(x=>x.key===key?{...x,...value}:x));
  async function submit(e){
    e.preventDefault();setBusy(true);setErr("");
    try{
      const order={customer,warehouse_id:warehouse,channel,items:items.map(({product_id,quantity})=>({product_id,quantity:Number(quantity)}))};
      await onSave(upstream?{external_order_id:external,order}:order);onClose();
    }catch(error){setErr(error.message);}finally{setBusy(false);}
  }
  return <Dialog title={upstream?"Publish upstream order":"Create core order"} onClose={onClose}><form onSubmit={submit}>
    <div className="form-grid">{upstream&&<label className="form-field full">External order ID<input required maxLength={120} pattern="[A-Za-z0-9_.-]+" value={external} onChange={e=>setExternal(e.target.value)}/></label>}
      <label className="form-field full">Customer<input required minLength={2} maxLength={120} value={customer} onChange={e=>setCustomer(e.target.value)} placeholder="Customer or business name"/></label>
      <label className="form-field">Warehouse<select required value={warehouse} onChange={e=>setWarehouse(e.target.value)}><option value="">Choose warehouse</option>{warehouses.map(w=><option key={w.id} value={w.id}>{w.name}</option>)}</select></label>
      <label className="form-field">Channel<select value={channel} onChange={e=>setChannel(e.target.value)}>{["Online","Store","Wholesale"].map(c=><option key={c}>{c}</option>)}</select></label></div>
    <div className="form-section"><h3>Order lines</h3>{items.map(i=><div className="item-row" key={i.key}><select aria-label="Product" required value={i.product_id} onChange={e=>edit(i.key,{product_id:e.target.value})}><option value="">Select product</option>{products.map(p=><option key={p.id} value={p.id}>{p.name} · {money(p.price_minor)}</option>)}</select><input type="number" aria-label="Quantity" min="1" max="1000" required value={i.quantity} onChange={e=>edit(i.key,{quantity:e.target.value})}/><button type="button" className="icon-btn" disabled={items.length===1} aria-label="Remove line" onClick={()=>setItems(old=>old.filter(x=>x.key!==i.key))}>×</button></div>)}
    <button type="button" className="secondary" disabled={items.length>=30} onClick={()=>setItems(old=>[...old,{key:globalThis.crypto?.randomUUID?.()||Math.random().toString(36).slice(2),product_id:"",quantity:1}])}>+ Add item</button></div>
    <p>{upstream?"Accepted asynchronously; the publisher sends the event through Kafka.":"Stock is reserved and a downstream snapshot is enqueued."}</p><ErrorText value={err}/>
    <div className="form-footer"><strong>{money(price)}</strong><button className="primary" disabled={busy}>{busy?"Submitting…":upstream?"Submit to upstream":"Confirm order"}</button></div></form></Dialog>;
}
