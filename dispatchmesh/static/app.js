"use strict";
const el=id=>document.getElementById(id);
const labels={shipments:"Отправления",journal_events:"События",overdue_open:"Ожидают после срока",late_delivery:"Доставлены с опозданием",quarantined:"В карантине",terminal_conflict:"Противоречие: отмена и доставка",deadline_divergence:"Не совпадает срок",missing_source:"Отсутствует источник",status_divergence:"Статусы отличаются",delivered:"Доставлено",in_transit:"В пути",packed:"Собрано",created:"Создано",cancelled:"Отменено",warehouse:"Склад",crm:"CRM",carrier:"Перевозчик"};
const tr=k=>labels[k]||k;
function node(tag,value){const n=document.createElement(tag);n.textContent=value;return n;}
const stamp=t=>new Date(t*1000).toISOString().replace("T"," ").slice(0,19)+" UTC";
function render(summary){
    el("status").textContent="Срез на "+stamp(summary.as_of);
    for(const k of ["shipments","journal_events","overdue_open","late_delivery","quarantined","terminal_conflict"]){
        const box=node("article","");
        box.append(node("strong",(summary.counts[k]||0).toLocaleString("ru-RU")),node("span",tr(k)));
        el("cards").append(box);
    }
    for(const e of summary.examples){
        const button=node("button",e.shipment);button.type="button";
        button.addEventListener("click",()=>{el("shipment").value=e.shipment;lookup(e.shipment);});
        const row=node("div","");row.className="row";
        row.append(button,node("span",e.flags.map(tr).join(" · ")));el("examples").append(row);
    }
}
let requestNumber=0;
async function lookup(id){
    const attempt=++requestNumber;
    const target=el("detail");target.textContent="Загрузка…";
    try {
        const res=await fetch("/api/shipment?id="+encodeURIComponent(id));
        if(attempt!==requestNumber)return;
        if(!res.ok){target.textContent=res.status===404?"Отправление не найдено":"Не удалось получить данные";return;}
        const data=await res.json(),list=node("ul","");
        if(attempt!==requestNumber)return;
        for(const [source,r] of Object.entries(data.sources)){
            list.append(node("li",tr(source)+": "+tr(r.status)+" · "+stamp(r.happened)+" · версия "+r.seq));
        }
        target.replaceChildren(node("h3",data.shipment+" · "+tr(data.state)),
            node("p","Источник статуса: "+tr(data.authority)+" · срок: "+stamp(data.due)),
            node("p",data.flags.map(tr).join(" · ")),list);
        const history=await fetch("/api/timeline?id="+encodeURIComponent(id));
        if(history.ok){
            const payload=await history.json(),timeline=node("ol","");
            for(const e of payload.events)timeline.append(node("li",stamp(e.happened)+" · "+tr(e.source)+" · "+tr(e.status)+" · "+e.event_id));
            if(attempt===requestNumber)target.append(node("h3","Последние события по времени источника"),timeline);
        }
    }catch{if(attempt===requestNumber)target.textContent="Локальный сервер недоступен";}
}
el("lookup").addEventListener("submit",event=>{event.preventDefault();lookup(el("shipment").value.trim());});
fetch("/api/summary").then(r=>{if(!r.ok)throw Error();return r.json()}).then(render).catch(()=>{el("status").textContent="Не удалось загрузить отчёт";});
