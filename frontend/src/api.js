import { useEffect, useState, useCallback } from "react";

let csrf = "";
export function setSession(user){ csrf=user?.csrf||""; }

export async function api(path, options={}) {
  const method=options.method||"GET";
  const headers={Accept:"application/json"};
  if(options.body!==undefined)headers["Content-Type"]="application/json";
  if(method!=="GET"&&csrf)headers["X-CSRF-Token"]=csrf;
  const response=await fetch(path,{method,headers,credentials:"same-origin",
    signal:options.signal,body:options.body===undefined?undefined:JSON.stringify(options.body)});
  const payload=await response.json().catch(()=>({detail:"Unexpected service response"}));
  if(!response.ok){
    if(response.status===401&&path!=="/api/auth/login"&&path!=="/api/auth/me")
      window.dispatchEvent(new Event("retailflow-session-expired"));
    throw new Error(typeof payload.detail==="string"?payload.detail:`Request failed (${response.status})`);
  }
  return payload;
}

export function useLoad(loader, deps=[]) {
  const [data,setData]=useState(null),[error,setError]=useState(""),[loading,setLoading]=useState(true);
  const [revision,setRevision]=useState(0);
  const refresh=useCallback(()=>setRevision(x=>x+1),[]);
  useEffect(()=>{
    let active=true;
    setLoading(true);setError("");
    Promise.resolve().then(loader).then(value=>{if(active)setData(value);}).catch(err=>{
      if(active)setError(err.message);
    }).finally(()=>{if(active)setLoading(false);});
    return()=>{active=false;};
    // The caller supplies values used by its loader (filters, ids, etc.).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  },[...deps,revision]);
  return {data,error,loading,refresh};
}
