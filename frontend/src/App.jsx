import React,{useEffect,useState} from "react";
import {api,setSession,useLoad} from "./api.js";
import {Overview,Orders,Inventory,Warehouses,Activity} from "./pages/Operations.jsx";
import {Integration,Upstream,Downstream,Reconciliation} from "./pages/Integration.jsx";
import {ErrorText,Load} from "./components.jsx";

const NAV=[
 ["overview","▦","Overview"],["upstream","↗","Upstream orders"],["integration","⇄","Integration hub"],
 ["orders","▤","Core orders"],["inventory","▣","Inventory"],["warehouses","⌂","Warehouses"],
 ["downstream","↘","Downstream"],["reconciliation","✓","Reconciliation"],["activity","☷","Activity log"]
];
const PAGES={overview:Overview,upstream:Upstream,integration:Integration,orders:Orders,inventory:Inventory,warehouses:Warehouses,downstream:Downstream,reconciliation:Reconciliation,activity:Activity};

function Login({onLogin}){
  const [email,setEmail]=useState(""),[password,setPassword]=useState(""),[error,setError]=useState(""),[busy,setBusy]=useState(false);
  async function submit(e){e.preventDefault();setBusy(true);setError("");try{onLogin(await api("/api/auth/login",{method:"POST",body:{email,password}}));}catch(err){setError(err.message);}finally{setBusy(false);}}
  return <section className="login-shell"><div className="login-art"><div className="brand"><span className="brand-mark">R</span>RetailFlow</div><h1>From order<br/>to fulfilment.</h1><p>One operations console for your connected retail supply chain.</p><div className="login-decoration"><span>UPSTREAM</span><span>EVENT STREAM</span><span>FULFILMENT</span></div></div><form className="login-card" onSubmit={submit}><div className="eyebrow">Operations workspace</div><h2>Sign in</h2><p>Access your retail operations account.</p><label htmlFor="email">Work email</label><input id="email" type="email" required autoComplete="username" value={email} onChange={e=>setEmail(e.target.value)}/><label htmlFor="password">Password</label><input id="password" type="password" required autoComplete="current-password" value={password} onChange={e=>setPassword(e.target.value)}/><button className="primary" disabled={busy}>{busy?"Signing in…":"Sign in →"}</button><ErrorText value={error}/></form></section>;
}
function Workspace({user,onLogout}){
  const [view,setView]=useState("overview"),[menu,setMenu]=useState(false),[revision,setRevision]=useState(0),[message,setMessage]=useState("");
  const [service,setService]=useState("Checking…");
  const catalog=useLoad(async()=>{const [warehouses,products]=await Promise.all([api("/api/warehouses"),api("/api/products")]);return {warehouses,products};},[revision]);
  useEffect(()=>{let active=true;fetch("/health/ready").then(r=>{if(active)setService(r.ok?"Core operational":"Core unavailable");}).catch(()=>{if(active)setService("Core unavailable");});return()=>{active=false;};},[revision]);
  useEffect(()=>{if(!message)return;const timer=setTimeout(()=>setMessage(""),4200);return()=>clearTimeout(timer);},[message]);
  const navigate=v=>{setView(v);setMenu(false);};
  const Page=PAGES[view],title=NAV.find(n=>n[0]===view)[2];
  async function logout(){try{await api("/api/auth/logout",{method:"POST"});onLogout();}catch(e){setMessage(e.message);}}
  return <main id="workspace"><aside className={"sidebar"+(menu?" open":"")}><div className="brand"><span className="brand-mark">R</span><div>RetailFlow<small>Enterprise operations</small></div></div><div className="nav-label">WORKSPACE</div><nav aria-label="Main navigation">{NAV.map(([key,icon,label])=><button key={key} className={"nav"+(view===key?" active":"")} aria-current={view===key?"page":undefined} onClick={()=>navigate(key)}><span aria-hidden="true" className="nav-icon">{icon}</span>{label}</button>)}</nav><div className="sidebar-bottom"><div className="mini-status"><span className={"dot"+(service.includes("unavailable")?" down":"")}></span>{service}</div><div className="user"><div className="avatar">{user.name.slice(0,1).toUpperCase()}</div><div><b>{user.name}</b><small>{user.role}</small></div><button className="icon-btn" title="Sign out" aria-label="Sign out" onClick={logout}>↪</button></div></div></aside><section className="main"><header className="topbar"><div className="crumb"><button className="icon-btn mobile-only" onClick={()=>setMenu(x=>!x)} aria-label="Toggle menu">☰</button><span>Workspace</span><span>/</span><strong>{title}</strong></div><div className="top-actions"><a className="api-link" href="/docs" target="_blank" rel="noreferrer">API docs ↗</a><button className="plain" onClick={()=>setRevision(x=>x+1)}>↻ Refresh</button></div></header><div className="content"><Load resource={catalog}>{data=><Page key={view} user={user} revision={revision} notify={setMessage} navigate={navigate} {...data}/>}</Load></div></section>{message&&<div id="toast" role="status">{message}</div>}</main>;
}
export default function App(){
  const [user,setUser]=useState(null),[checking,setChecking]=useState(true);
  function login(value){setSession(value);setUser(value);}
  function logout(){setSession(null);setUser(null);}
  useEffect(()=>{let live=true;api("/api/auth/me").then(v=>{if(live)login(v);}).catch(()=>{}).finally(()=>{if(live)setChecking(false);});window.addEventListener("retailflow-session-expired",logout);return()=>{live=false;window.removeEventListener("retailflow-session-expired",logout);};},[]);
  return checking?<div className="loading">Opening workspace…</div>:user?<Workspace user={user} onLogout={logout}/>:<Login onLogin={login}/>;
}
