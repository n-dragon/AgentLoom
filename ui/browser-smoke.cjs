const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const { mkdtemp, rm } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
(async()=>{
 const directory = await mkdtemp(join(tmpdir(), 'agentengine-ui-browser-'));
 const browser = await chromium.launch({headless:true, executablePath:process.env.CHROMIUM_PATH || undefined});
 try {
 const page=await browser.newPage({viewport:{width:1440,height:900},acceptDownloads:true});
 const errors=[];page.on('pageerror',err=>errors.push(err.message));
 await page.goto(process.env.UI_URL || 'http://127.0.0.1:8080/');
 await page.getByRole('heading',{name:'Overview',exact:true}).waitFor();

 async function create(kind,values,checks=[]){
   await page.locator('#navigation').getByRole('link',{name:new RegExp('^'+({skill:'Skills',mcp:'MCP servers',agent:'Agents',workflow:'Workflows',model:'Models',provider:'Model providers',trigger:'Triggers'}[kind]))}).click();
   await page.getByRole('button',{name:'New '+({mcp:'MCP server',provider:'model provider'}[kind]||kind)}).first().click();
   for(const [key,val] of Object.entries(values)){
     const input=page.locator('#field-'+key);
     if(await input.evaluate(e=>e.tagName==='SELECT')) await input.selectOption(val);
     else await input.fill(String(val));
   }
   for(const name of checks) await page.getByRole('checkbox',{name,exact:true}).check();

   await page.locator('#save-definition').click();
   await page.getByRole('dialog').waitFor({state:'hidden'});
   assert.ok(await page.getByText('Created '+values.id+'.',{exact:true}).isVisible());
 }
 await create('skill',{id:'review',description:'Review changes',instructions:'Inspect diff.',source:'skills/review'});
 await create('mcp',{id:'github',command:'github-mcp-server',args:'["stdio"]',secrets:'GITHUB_TOKEN'});
 await create('provider',{id:'openrouter',engine:'opencode',prefix:'openrouter',secrets:'OPENROUTER_API_KEY'});
 await create('model',{id:'review-model',provider:'openrouter',name:'anthropic/claude'});
 assert.ok(await page.getByText('openrouter · openrouter/anthropic/claude',{exact:true}).isVisible());
 await create('agent',{id:'reviewer',engine:'claude-code',model:'review-model',input_model:'fixture_models:Input',output_model:'fixture_models:Output',prompt:'Review "changes"\ncarefully',allowed_secrets:'GITHUB_TOKEN, OPENROUTER_API_KEY'},['review','github']);
 await create('workflow',{id:'review-flow',input_model:'fixture_models:Input',output_model:'fixture_models:Output',handler:'fixture_models:handle'});
 await create('trigger',{id:'daily',configuration:'0 9 * * *',workflow:'review-flow'});
 await page.getByText('daily',{exact:true}).waitFor(); assert.ok(await page.getByText('Draft',{exact:true}).isVisible());
 await page.locator('#navigation').getByRole('link',{name:/^Agents/}).click(); await page.getByText('reviewer',{exact:true}).waitFor();
 await page.getByRole('button',{name:'Edit',exact:true}).click();
 await page.locator('#field-prompt').fill('Updated');
 await page.locator('#save-definition').click(); await page.getByRole('dialog').waitFor({state:'hidden'});
 // Leaving a modified form asks first; dismissing keeps the input.
 await page.getByRole('button',{name:'Edit',exact:true}).click();
 await page.locator('#field-prompt').fill('Unsaved');
 page.once('dialog',d=>d.dismiss()); await page.getByRole('button',{name:'Cancel',exact:true}).click();
 assert.equal(await page.locator('#field-prompt').inputValue(),'Unsaved');
 page.once('dialog',d=>d.accept()); await page.getByRole('button',{name:'Cancel',exact:true}).click();
 await page.getByRole('dialog').waitFor({state:'hidden'});
 assert.ok(await page.getByText('Changes not exported',{exact:true}).isVisible());
 let download=page.waitForEvent('download'); await page.getByRole('button',{name:'Export Python'}).click(); await (await download).saveAs(join(directory,'agentengine_definitions.py'));
 download=page.waitForEvent('download'); await page.getByRole('button',{name:'Export JSON'}).click(); await (await download).saveAs(join(directory,'agentengine-workspace.json'));
 await page.locator('#navigation').getByRole('link',{name:/^Skills/}).click(); await page.getByRole('button',{name:'SKILL.md',exact:true}).click();
 page.once('dialog',d=>d.accept()); await page.getByRole('button',{name:'Delete',exact:true}).click(); await page.getByText(/This definition is referenced/).waitFor();
 assert.ok(await page.getByText('In-memory workspace',{exact:true}).isVisible());
 // The default host is intentionally ephemeral; reload then manually restore.
 await page.reload(); await page.getByRole('heading',{name:'Skills',exact:true}).waitFor();
 assert.ok(await page.getByText('No skills yet',{exact:true}).isVisible());
 await page.locator('#import-file').setInputFiles(join(directory,'agentengine-workspace.json'));
 await page.getByText('Workspace imported.',{exact:true}).waitFor();
 await page.getByText('review',{exact:true}).waitFor();
 // Load an actual report-shaped snapshot, then search across all concepts.
 await page.locator('#navigation').getByRole('link',{name:'Agent Runs',exact:true}).click();
 await page.locator('#run-report-file').setInputFiles({name:'runs.json',mimeType:'application/json',buffer:Buffer.from(JSON.stringify({limit:20,status:null,runs:[{
   workflow_run_id:'run-1',workflow_id:'review-flow',submission_id:null,status:'failed',version:'1',created_at:'2026-12-21T10:00:00.000Z',
   deadline_at:'2026-12-21T11:00:00.000Z',ended_at:'2026-12-21T10:05:00.000Z',duration_ms:300000,failure_reason:'backend_failed',usage:{input_tokens:900,output_tokens:100,cost_usd:0.25},steps:[
     {kind:'code',key:'prepare',agent_id:null,status:'completed',attempts:1,failed_attempts:0,failure_reason:null,attempt_diagnostics:[]},
     {kind:'agent',key:'review',agent_id:'reviewer',status:'failed',attempts:1,failed_attempts:1,failure_reason:'backend_failed',
     attempt_diagnostics:[{model_id:'review-model',model_fallback:false,technical_exit_code:1,failure_reason:'backend_failed'}]}
   ]}]}))});
 await page.getByText('Run report imported.',{exact:true}).waitFor();
 await page.getByText('reviewer',{exact:true}).click();
 assert.ok(await page.getByText('run-1',{exact:true}).isVisible());
 assert.ok(await page.getByText('Attempt 1 · review-model · exit code 1 · backend_failed',{exact:true}).isVisible());
 await page.getByLabel('Filter agent runs by status').selectOption('completed');
 await page.getByText('No matching agent runs',{exact:true}).waitFor();
 await page.getByLabel('Filter agent runs by status').selectOption('attention');
 await page.getByText('reviewer',{exact:true}).click();
 // From the failed agent step to its workflow run, which is already open.
 await page.getByRole('button',{name:'Open workflow run',exact:true}).click();
 await page.getByRole('heading',{name:'Workflow Runs',exact:true}).waitFor();
 assert.ok(await page.getByText('prepare',{exact:true}).isVisible());
 await page.getByText('5 min',{exact:true}).waitFor();
 assert.equal(await page.locator('#notice').isVisible(),false);
 await page.getByRole('button',{name:/^Completed/}).click();
 await page.getByText('No matching workflow runs',{exact:true}).waitFor();
 await page.locator('#navigation').getByRole('link',{name:'Overview',exact:true}).click();
 await page.getByText('Needs attention',{exact:true}).last().waitFor();
 assert.ok(await page.getByText('review-flow',{exact:true}).isVisible());
 await page.getByLabel('Search all concepts').fill('review');
 await page.getByRole('heading',{name:'Search',exact:true}).waitFor();
 assert.ok(await page.getByText('reviewer',{exact:true}).count() >= 2);
 await page.getByLabel('Concept type').selectOption('agent-run');
 assert.equal(await page.getByText('1 result',{exact:true}).count(),1);
 await page.getByRole('button',{name:'Open',exact:true}).click();
 await page.getByRole('heading',{name:'Agent Runs',exact:true}).waitFor();
 assert.ok(await page.getByText('run-1',{exact:true}).isVisible());
 await page.setViewportSize({width:390,height:844}); assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth),390);
 await page.locator('#navigation').getByRole('link',{name:/^Overview/}).click(); assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth),390);
 assert.deepEqual(errors,[]);
 // Serve a host-owned adapter and emulate an authorized host transport.
 const hostPage=await browser.newPage({viewport:{width:1280,height:900}}); hostPage.setDefaultTimeout(5000);
 let hostSnapshot={agent:[],workflow:[],mcp:[],skill:[],trigger:[]};
 let rejectWrite=false;
 await hostPage.route('**/host-adapter.mjs',route=>route.fulfill({contentType:'text/javascript',body:`
   export const hostAdapter = {
     label:'Fixture host',
     description:'Persisted by fixture host.',
     async loadWorkspace(){const r=await fetch('/fixture/workspace'); if(!r.ok) throw Error('load failed'); return r.json();},
     async loadRunsReport(){return {limit:20,status:null,errors:{down:'timed out'},runs:[{workflow_run_id:'run-1',workflow_id:'flow',submission_id:'sub-1',
       instance:'alpha',status:'completed',version:'1',created_at:'2026-12-21T10:00:00.000Z',deadline_at:'2026-12-21T11:00:00.000Z',ended_at:null,duration_ms:null,failure_reason:null,
       steps:[{kind:'agent',key:'review',agent_id:'reviewer',status:'completed',attempts:1,failed_attempts:0,failure_reason:null,attempt_diagnostics:[]}]}]};},
     async loadInstances(){return [{name:'alpha',state:'running',error:null,last_at:null,last_outcome:null,details:['engine codex'],result_at:'2026-12-21T10:00:00Z',
       result:[{text:'flow #7: done',url:'https://example.com/7'},{text:'unsafe',url:'javascript:alert(1)'}]}];},
     async loadReports(){return [{instance:'alpha',error:null,title:'Weekly',at:'2026-12-21T10:00:00Z',summary:null,sections:[{title:'Waiting',note:null,
       items:[{text:'<b>Decide</b>',detail:null,url:null,tone:'warn'},...Array.from({length:9},(_,n)=>({text:'item '+n,detail:null,url:null,tone:null}))]}]},{instance:'beta',error:null,title:'Broken'}];},
     async loadRunDetail(run){if(run.submission_id!=='sub-1')throw Error('unknown');return {input:{tick:1},result:null,result_lines:[],source:{file:'flows',text:'async def handler(): ...'},
       steps:[{key:'review',output:{verdict:'ok'},attempts:[{status:'committed',model:'m',startedAt:'2026-12-21T10:00:00Z',endedAt:'2026-12-21T10:01:30Z',failure:null,
         observations:{transcript:[{role:'tool',text:'Bash {"command": "ls"}'},{role:'result',text:'<i>file</i>'}],tool_calls:[]}}]}],
       logs:[{title:'Application logs',lines:['10:00:00 started'],truncated:false,error:null}]};},
     async loadSecrets(){return [{target:'managers',names:Object.keys(window.stored??={GH_TOKEN:'old'}),error:null},{target:'watch',names:[],error:'the secret store did not answer'}];},
     async saveSecret(target,name,value){if(value==='refused')throw Error('the secret store refused the change');window.stored[name]=value;},
     async deleteSecret(target,name){delete window.stored[name];},
     async assistantReady(){return true;},
     async askAssistant(question){(window.asked??=[]).push(question);if(question.messages.at(-1).text==='fail')throw Error('engine_failed');
       const save={agent:[],workflow:[],model:[],provider:[],mcp:[],skill:[],trigger:[]};
       if(window.asked.length===1)save.model=[{id:'proposed',provider:'absent',name:'x'}];
       else save.skill=[{id:'host-skill',description:'<b>Proposed</b>',instructions:'Review',source:'skills/host-skill'}];
       return {reply:'I propose <i>this</i>.',forgotten:0,sources:[{instance:'alpha',submission:null},{instance:'alpha',submission:'sub-1'},{instance:'alpha',submission:'sub-1',code:'handler'}],proposal:{save,delete:[],files:[{name:'flows.py',content:'x = 1'}]}};},
     async saveWorkspace(snapshot){const r=await fetch('/fixture/workspace',{method:'PUT',body:JSON.stringify(snapshot)});if(!r.ok)throw Error('Host rejected write');},
   };
 `}));
 await hostPage.route('**/fixture/workspace',async route=>{
   if(route.request().method()==='PUT'){
     if(rejectWrite) return route.fulfill({status:409,body:'Conflict'});
     hostSnapshot=JSON.parse(route.request().postData());
     return route.fulfill({status:204});
   }
   return route.fulfill({json:hostSnapshot});
 });
 await hostPage.goto(process.env.UI_URL || 'http://127.0.0.1:8080/');
 await hostPage.locator('#navigation').getByRole('link',{name:'Skills',exact:true}).click();
 await hostPage.getByRole('button',{name:'New skill',exact:true}).first().click();
 await hostPage.locator('#field-id').fill('host-skill');
 await hostPage.locator('#field-description').fill('Host saved skill');
 await hostPage.locator('#field-instructions').fill('Review');
 await hostPage.locator('#field-source').fill('skills/host-skill');
 await hostPage.locator('#save-definition').click();
 await hostPage.getByText('Created host-skill.',{exact:true}).waitFor();
 assert.equal(hostSnapshot.skill[0].id,'host-skill');
 await hostPage.reload();
 await hostPage.getByText('host-skill',{exact:true}).waitFor();
 rejectWrite=true;
 await hostPage.getByRole('button',{name:'Edit',exact:true}).click();
 await hostPage.locator('#field-description').fill('Rejected mutation');
 await hostPage.locator('#save-definition').click();
 await hostPage.getByText('Host rejected write',{exact:true}).waitFor();
 assert.equal(hostSnapshot.skill[0].description,'Host saved skill');
 hostPage.once('dialog',d=>d.accept()); await hostPage.getByRole('button',{name:'Cancel',exact:true}).click();
 assert.ok(await hostPage.getByText('Host saved skill',{exact:true}).isVisible());
 // Host views: instances, their reports and one run in depth.
 await hostPage.locator('#navigation').getByRole('link',{name:'Follow-up',exact:true}).click();
 await hostPage.getByText('<b>Decide</b>',{exact:true}).waitFor();
 assert.equal(await hostPage.getByText('item 8',{exact:true}).isVisible(),false);
 await hostPage.getByText('2 more',{exact:true}).click(); await hostPage.getByText('item 8',{exact:true}).waitFor();
 assert.ok(await hostPage.getByText('Report of beta is not in the expected format.',{exact:true}).isVisible());
 await hostPage.locator('#navigation').getByRole('link',{name:'Overview',exact:true}).click();
 await hostPage.getByText('Missing from this report: down (timed out)',{exact:true}).waitFor();
 assert.equal(await hostPage.getByRole('link',{name:'flow #7: done',exact:true}).getAttribute('href'),'https://example.com/7');
 assert.equal(await hostPage.getByRole('link',{name:'unsafe',exact:true}).count(),0);
 await hostPage.getByRole('button',{name:'View runs of alpha',exact:true}).click();
 await hostPage.locator('.run-summary').click();
 await hostPage.getByText('Attempt 1 · committed · m · 1 min 30 s',{exact:true}).waitFor();
 for(const [title,content] of [['Interactions (2 messages)','<i>file</i>'],['Output','"verdict": "ok"'],['Workflow input','"tick": 1'],
   ['Workflow code: flows','async def handler()'],['Application logs (1 line)','10:00:00 started']]){
   await hostPage.getByText(title,{exact:true}).click();
   await hostPage.getByText(content).waitFor();
 }
 // Assistant: a refused proposal, a corrected one, nothing applied before the click, no secret value sent.
 assert.equal(await page.getByRole('button',{name:'Ask',exact:true}).count(),0);
 for(const name of ['Agents','Workflow Runs','Secrets','Overview']){ await hostPage.locator('#navigation').getByRole('link',{name,exact:true}).click(); assert.ok(await hostPage.getByRole('button',{name:'Ask',exact:true}).isVisible(),name); }
 await hostPage.getByRole('button',{name:'Ask',exact:true}).click();
 const message=hostPage.getByLabel('Message',{exact:true});
 await message.fill('use ghp_'+'x'.repeat(36)); await message.press('Enter');
 await hostPage.getByText(/looks like it contains a secret value/).waitFor();
 await message.fill('fail'); await message.press('Enter');
 await hostPage.getByText('No answer: engine_failed',{exact:true}).waitFor(); assert.equal(await message.inputValue(),'fail');
 await hostPage.evaluate(()=>{window.asked=[];});
 await message.fill('Improve my skill'); await message.press('Enter');
 await hostPage.getByText('Cannot be applied: Choose an existing model provider.',{exact:true}).waitFor();
 await hostPage.getByRole('button',{name:'Ask for a correction',exact:true}).click();
 const applyButton=hostPage.getByRole('button',{name:'Apply',exact:true}); await applyButton.waitFor();
 await hostPage.getByText('skill host-skill',{exact:true}).click();
 assert.ok(await hostPage.getByText('<b>Proposed</b>',{exact:true}).isVisible());
 assert.ok(await hostPage.getByText('Host saved skill',{exact:true}).isVisible());
 assert.equal(hostSnapshot.skill[0].description,'Host saved skill');
 const asked=await hostPage.evaluate(()=>window.asked[1]);
 assert.deepEqual([asked.messages.length,asked.secrets,asked.workspace.skill[0].id,asked.page],[3,['GH_TOKEN'],'host-skill','Overview']);
 await applyButton.click(); await hostPage.locator('.chat-form').getByText('Host rejected write',{exact:true}).waitFor(); // still refused by the host
 rejectWrite=false; await applyButton.click(); await hostPage.getByText('Applied to your definitions',{exact:true}).waitFor();
 assert.equal(hostSnapshot.skill[0].description,'<b>Proposed</b>');
 // A source opens its run, and the conversation is still there afterwards.
 await hostPage.getByRole('button',{name:'alpha run sub-1',exact:true}).last().click();
 await hostPage.getByRole('heading',{name:'Workflow Runs',exact:true}).waitFor(); await hostPage.locator('.run-details[open]').waitFor();
 await hostPage.getByText('Applied to your definitions',{exact:true}).waitFor();
 await message.fill('Why did this run fail?'); await message.press('Enter'); await hostPage.waitForFunction(()=>window.asked.length===3);
 assert.equal(await hostPage.evaluate(()=>window.asked[2].page),'Workflow Runs; run sub-1 of alpha');
 // Explain: one click from a run or from the panel, in the language of the browser, with the panel closed or open.
 await message.press('Escape'); assert.equal(await message.isVisible(),false);
 await hostPage.locator('.run-details[open]').getByRole('button',{name:'Explain',exact:true}).click(); await hostPage.waitForFunction(()=>window.asked.length===4);
 assert.equal(await hostPage.evaluate(()=>window.asked[3].messages.at(-1).text),'Explain this run (flow, alpha, submission sub-1).');
 await hostPage.getByRole('button',{name:'alpha run sub-1 (code handler)',exact:true}).last().waitFor();
 await hostPage.evaluate(()=>Object.defineProperty(navigator,'language',{value:'fr-FR',configurable:true}));
 await hostPage.getByRole('button',{name:'Explain this page',exact:true}).click(); await hostPage.waitForFunction(()=>window.asked.length===5);
 assert.equal(await hostPage.evaluate(()=>window.asked[4].messages.at(-1).text),'Explain this page. Answer in French.');
 await message.press('Escape'); assert.equal(await message.isVisible(),false);
 // Secrets: write-only, kept on failure, cleared once saved.
 assert.equal(await page.getByRole('link',{name:'Secrets',exact:true}).count(),0);
 await hostPage.locator('#navigation').getByRole('link',{name:'Secrets',exact:true}).click();
 await hostPage.getByText('Secrets of watch could not be read: the secret store did not answer',{exact:true}).waitFor();
 await hostPage.getByRole('button',{name:'Replace GH_TOKEN of managers',exact:true}).click();
 assert.equal(await hostPage.getByLabel('Name',{exact:true}).inputValue(),'GH_TOKEN');
 const secretValue=hostPage.getByLabel('Value',{exact:true});
 assert.equal(await secretValue.getAttribute('type'),'password');
 await secretValue.fill('refused'); await hostPage.getByRole('button',{name:'Save secret',exact:true}).click();
 await hostPage.getByText('the secret store refused the change',{exact:true}).waitFor(); assert.equal(await secretValue.inputValue(),'refused');
 await hostPage.getByLabel('Name',{exact:true}).fill('NEW_KEY'); await secretValue.fill('s3cret'); await hostPage.getByRole('button',{name:'Save secret',exact:true}).click();
 await hostPage.getByText('Saved NEW_KEY for managers.',{exact:true}).waitFor(); await hostPage.getByText('NEW_KEY',{exact:true}).waitFor();
 assert.equal(await secretValue.inputValue(),''); assert.equal((await hostPage.content()).includes('s3cret'),false);
 assert.equal(await hostPage.evaluate(()=>window.stored.NEW_KEY),'s3cret');
 hostPage.once('dialog',d=>d.accept()); await hostPage.getByRole('button',{name:'Delete NEW_KEY of managers',exact:true}).click();
 await hostPage.getByText('Deleted NEW_KEY of managers.',{exact:true}).waitFor(); await hostPage.getByText('NEW_KEY',{exact:true}).waitFor({state:'detached'});
 await hostPage.setViewportSize({width:390,height:844}); assert.equal(await hostPage.evaluate(()=>document.documentElement.scrollWidth),390);
 await hostPage.close();
 console.log('Browser smoke: all resources, ephemeral reload/import, export, guarded deletion, report inspection, global search, host-backed persistence, host views, secrets and mobile layout.');
 } finally { await browser.close(); await rm(directory,{recursive:true,force:true}); }
})().catch(err=>{console.error(err);process.exit(1)});
