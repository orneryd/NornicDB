import {test,expect} from '@playwright/test';
import {fixture} from './fixture.mjs';

test('creating a private workspace opens an empty chat list and handles empty history',async({page})=>{
 await fixture(page);
 const errors=[];page.on('pageerror',error=>errors.push(error.message));
 let configured=false,searches=0;
 const thread={id:'first-chat',title:'New chat',archived:false,database:'catalog',updated_at:new Date().toISOString()};
 await page.route('**/api/bifrost/**',async route=>{
  const request=route.request(),url=new URL(request.url());let data;
  if(url.pathname.endsWith('/workspace')){
   if(request.method()==='POST')configured=true;
   data={configured,username:'admin',suggested_database:'admin-chats',...(configured?{database:'admin-chats'}:{})};
  }else if(url.pathname.endsWith('/status'))data={model:'qwen3.5-0.8b',heimdall:{enabled:true}};
  else if(url.pathname.endsWith('/conversations/search')){searches++;data=null;}
  else if(url.pathname.endsWith('/autocomplete'))data={suggestion:''};
  else if(url.pathname.endsWith('/conversations/first-chat'))data={thread,messages:null};
  else if(url.pathname.endsWith('/conversations'))data=request.method()==='POST'?thread:null;
  else throw new Error('Unexpected assistant request: '+url.pathname);
  await route.fulfill({json:data});
 });
 await page.goto('/workspace/catalog?assistant=open');
 await page.getByRole('button',{name:'Create private workspace',exact:true}).click();
 await expect(page.getByText('No chats yet.',{exact:true})).toBeVisible();
 await page.getByRole('button',{name:'New chat',exact:true}).first().click();
 await expect(page.getByRole('textbox',{name:'Message the assistant'})).toBeVisible();
 await page.getByRole('searchbox',{name:'Search previous chats'}).fill('missing');
 await expect(page.getByRole('textbox',{name:'Message the assistant'})).toBeVisible();
 await expect.poll(()=>searches).toBe(1);
 expect(errors).toEqual([]);
 await page.reload();
 await expect(page.getByRole('textbox',{name:'Message the assistant'})).toBeVisible();
 expect(errors).toEqual([]);
});

for(const stalled of ['workspace','conversations']){
 test(`a stalled ${stalled} read leaves loading and can be retried`,async({page})=>{
  await fixture(page);
  let failedOnce=false;
  await page.route('**/api/bifrost/**',route=>{
   const endpoint=new URL(route.request().url()).pathname.split('/').at(-1);
   if(endpoint===stalled&&!failedOnce){failedOnce=true;return;}
   if(endpoint==='workspace')return route.fulfill({json:{configured:true,username:'admin',suggested_database:'admin-chats',database:'admin-chats'}});
   if(endpoint==='conversations')return route.fulfill({json:[]});
   if(endpoint==='status')return route.fulfill({json:{model:'qwen3.5-0.8b',heimdall:{enabled:true}}});
   return route.fulfill({json:{suggestion:''}});
  });
  await page.goto('/workspace/catalog?assistant=open');
  await expect(page.getByRole('alert').filter({hasText:'The assistant took too long to load.'})).toBeVisible({timeout:15_000});
  await page.getByRole('button',{name:'Retry',exact:true}).click();
  await expect(page.getByText('No chats yet.',{exact:true})).toBeVisible();
  await expect(page.getByText('The assistant took too long to load.',{exact:false})).toHaveCount(0);
 });
}
