import { ArrowRight, ArrowUpRight, Github, Terminal, Workflow, FileCode2 } from "lucide-react";
import { Demo, Copy, Navigation } from "./interactive";

const repo = "https://github.com/dagfoundry/dagfoundry";
const docs = repo + "/blob/HEAD/docs/";
const setup = `git clone ${repo}.git
cd dagfoundry
uv sync
uv run dagfoundry validate examples/customer.yaml`;

function Logo(){
  return <a href="#" className="flex items-center gap-2 text-[22px] font-[710] tracking-[-1px]">
    <img src="/icon.svg" alt="" width="33" height="33"/>DagFoundry
  </a>
}

function Waves(){
  return <svg aria-hidden className="waves" viewBox="0 0 1440 620" preserveAspectRatio="none" fill="none">
    <defs>
      <linearGradient id="ink">
        <stop stopColor="#416fff" stopOpacity=".55"/><stop offset="1" stopColor="#82a5ff" stopOpacity="0"/>
      </linearGradient>
      <g id="ribbons" stroke="url(#ink)" strokeWidth=".9">
        {Array.from({length:48},(_,i)=><path key={i} d={`M-20 ${100+i*7} C145 ${104+i*10} 125 ${534-i*6} 536 ${545+i*2}`}/>)}
      </g>
    </defs>
    <use href="#ribbons"/><use href="#ribbons" transform="translate(1440 0) scale(-1 1)"/>
  </svg>
}

export default function Home(){
 return <>
  <header className="border-b border-slate-200">
   <div className="wrap relative flex h-[76px] items-center justify-between">
    <Logo/><Navigation docs={docs}/>
    <a className="btn dark" href="#quickstart">Get started <ArrowRight size={16}/></a>
   </div>
  </header>
  <main>
   <div className="relative isolate">
    <Waves/>
    <section className="hero text-center px-5">
      <a href={docs+"plan.md"} className="badge inline-flex items-center gap-2 rounded-full">
        <span className="size-1.5 rounded-full bg-blue-600 ring-4 ring-blue-100"/>v0.1 Developer preview <ArrowUpRight size={14}/>
      </a>
      <h1>Airflow pipelines,<br/><span>defined in YAML.</span></h1>
      <p>DagFoundry compiles YAML into native Apache Airflow DAGs.<br className="hidden md:block"/> Validate workflows locally without installing Airflow.</p>
      <div className="flex justify-center gap-3">
        <a className="btn primary" href="#quickstart">Get started <ArrowRight size={18}/></a>
        <a className="btn" href={repo}><Github size={19} fill="currentColor"/>View on GitHub</a>
      </div>
    </section>
    <Demo/>
   </div>
   <section id="features" className="content py-24">
     <h2>From YAML to a running DAG</h2>
     <div className="grid gap-9 md:grid-cols-3 mt-10">
      {[
       [FileCode2,"Define the pipeline","Set schedules, tasks and retries in one YAML file. Use needs to specify which tasks run first.","Schema","schema"],
       [Terminal,"Catch mistakes locally","Find missing dependencies, cycles and invalid parameters in your terminal or CI. Each error points to a file and line.","Diagnostics","diagnostics"],
       [Workflow,"Load into Airflow 3","Use DAGFactory to build native DAGs in your Airflow environment. Keep your existing operators and scheduler.","Airflow setup","authoring.md#load-the-dags-in-airflow"]
      ].map(([Icon,title,body,label,url])=><article key={String(title)} className="flex flex-col items-start">
       <Icon size={26} className="text-blue-600"/><h3 className="mt-5 mb-2 font-semibold text-xl tracking-tight">{String(title)}</h3>
       <p className="text-slate-600 leading-7 mb-4">{String(body)}</p>
       <a className="more mt-auto" href={docs+String(url)+(String(url).includes("#")?"":".md")}>{String(label)} <ArrowUpRight size={15}/></a>
      </article>)}
     </div>
   </section>
   <section id="quickstart" className="border-y border-slate-200 bg-slate-50 py-20">
     <div className="content grid lg:grid-cols-[1fr_1.6fr] gap-10 items-center">
      <div><h2>Try DagFoundry</h2>
      <p className="text-slate-600 leading-7 my-4">The developer preview runs from source. With Git and <a className="underline" href="https://docs.astral.sh/uv/">uv</a> installed, validate your first example locally. Provider checks run separately in Airflow.</p>
      <a className="more" href={docs+"authoring.md"}>Read the guide <ArrowUpRight size={16}/></a></div>
      <div className="min-w-0 bg-[#101828] text-white rounded-2xl p-6">
       <div className="flex justify-between items-center mb-4 text-sm text-slate-300">Terminal <Copy value={setup}/></div>
       <pre className="overflow-auto text-[13px] leading-7">{setup}</pre>
      </div>
     </div>
   </section>
  </main>
  <footer className="wrap flex gap-6 flex-wrap items-center justify-between py-10"><Logo/>
    <div className="flex gap-6 text-sm"><a href={docs+"plan.md"}>Roadmap</a><a href={repo}>GitHub</a><a href={repo+"/blob/HEAD/LICENSE"}>Apache 2.0</a></div>
  </footer>
 </>
}
