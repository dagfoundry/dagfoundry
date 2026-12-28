"use client";
import {useState} from "react";
import {Menu,X,ArrowUpRight,Check,Copy as Clipboard,FileCode2,ChevronDown,Database,Workflow,Braces,ShieldCheck,HardDrive, CircleCheck} from "lucide-react";

export function Navigation({docs}:{docs:string}){
 const [open,set]=useState(false);
 return <>
  <button className="md:hidden order-last" aria-label="Toggle navigation" aria-expanded={open} onClick={()=>set(!open)}>{open?<X/>:<Menu/>}</button>
  <nav className={open?"open":""} onClick={()=>set(false)}>
   <a href="#features">Features</a><a href="#example">Examples</a>
   <a href={docs+"authoring.md"}>Docs <ArrowUpRight size={14}/></a>
   <a href={docs+"plan.md"}>Roadmap</a>
  </nav>
 </>
}

export function Copy({value}:{value:string}){
 const [state,set]=useState("Copy");
 return <button title={state} aria-label={state} className="flex items-center gap-1 p-1 hover:text-blue-500" onClick={async()=>{
   try{await navigator.clipboard.writeText(value); set("Copied")}catch{set("Copy failed")}
   setTimeout(()=>set("Copy"),1800);
 }}>{state==="Copied"?<Check size={17}/>:<Clipboard size={17}/>}<span aria-live="polite" className="text-xs">{state==="Copy failed"?state:""}</span></button>
}

const examples = [
 {name:"orders",tasks:["extract","transform","validate","load"]},
 {name:"customers",tasks:["fetch","clean","publish"]},
 {name:"inventory",tasks:["sync","audit"]}
];

export function Demo(){
 const [index,set]=useState(0);
 const {name,tasks}=examples[index];
 const branch=tasks.length===4;
 const lines=["version: 1","","pipeline:", "  name: "+name+"_pipeline",'  schedule: "@daily"','  start_date: "2026-01-01"',"","tasks:",
 ...tasks.flatMap((task,i)=>["  "+task+":","    uses: shell.run@1","    with:","      command: python "+task+".py",...(i?["    needs: ["+(branch?(i===3?"transform, validate":"extract"):tasks[i-1])+"]"]:[]),""])];
 return <section id="example" className="content demo grid md:grid-cols-[42%_58%]" aria-label="Pipeline examples">
  <div className="min-w-0 border-slate-200 md:border-r">
   <div className="bar">
    <label className="relative flex items-center gap-2 cursor-pointer">
     <FileCode2 className="text-blue-600" size={18}/><span className="font-mono">{name}.yaml</span><ChevronDown size={15}/>
     <select aria-label="Choose pipeline example" className="absolute inset-0 w-full opacity-0 cursor-pointer" value={index} onChange={e=>set(+e.target.value)}>
       {examples.map(({name},i)=><option value={i} key={name}>{name}.yaml</option>)}
     </select>
    </label>
    <Copy value={lines.join("\n")}/>
   </div>
   <pre key={name} tabIndex={0} className="source">{lines.map((line,i)=>{
     const [key,value]=line.split(":");
     return <div key={i}><span className="number">{i+1}</span><span className="text-[#305ae3]">{key}</span>{line&&":"}<span className={value?.includes('"')?"text-emerald-700":"text-[#9948b8]"}>{value}</span></div>
   })}</pre>
  </div>
  <div>
   <div className="bar"><span className="flex gap-2 items-center"><Workflow size={18}/> DAG preview</span>
    <span className="valid"><CircleCheck size={14}/>Valid</span></div>
   <div className="graph" key={name}>
    <svg viewBox="0 0 600 340" preserveAspectRatio="none" className="absolute inset-0 size-full" fill="none" stroke="#7295fc" strokeWidth="1.6">
     {branch?<path d="M96 170H174Q190 170 190 154V101Q190 85 206 85H394Q410 85 410 101V154Q410 170 426 170H504 M174 170Q190 170 190 186V239Q190 255 206 255H394Q410 255 410 239V186Q410 170 426 170"/>:<path d="M96 170H504"/>}
    </svg>
    {tasks.map((task,i)=>{
     const last=i===tasks.length-1;
     const Icon=i===0?Database:last?HardDrive:i===1?Braces:ShieldCheck;
     return <div key={task} className="task" style={{left:i===0?"16%":last?"84%":"50%",top:branch&&i>0&&!last?(i===1?"25%":"75%"):"50%"}}>
       {i>0&&<i/>}<span className={i===0?"blue":last?"orange":i===1?"violet":"green"}><Icon size={18}/></span>{task}{!last&&<i className="output"/>}
     </div>
    })}
   </div>
  </div>
 </section>
}
