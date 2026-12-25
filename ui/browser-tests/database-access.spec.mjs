import {expect,test} from '@playwright/test';
import {fixture} from './fixture.mjs';

const box=(page,role,name)=>page.getByRole('checkbox',{name:`Allow ${role} to access ${name}`,exact:true});
const row=(page,role)=>page.getByRole('group',{name:`Database grants for ${role}`,exact:true});

test('"all databases" is a choice of its own and a role that opens nothing says so',async({page})=>{
 const state=await fixture(page);
 state.roleDatabases=[{role:'admin',databases:['*']},{role:'editor',databases:['catalog']},{role:'viewer',databases:[]}];
 await page.goto('/security/database-access');

 await expect(box(page,'admin','all databases')).toBeChecked();
 await expect(box(page,'admin','research')).toBeChecked();
 await expect(box(page,'editor','all databases')).not.toBeChecked();
 await expect(box(page,'editor','catalog')).toBeChecked();
 await expect(box(page,'editor','research')).not.toBeChecked();
 await expect(box(page,'viewer','all databases')).not.toBeChecked();
 await expect(box(page,'viewer','catalog')).not.toBeChecked();
 await expect(row(page,'viewer').getByText('no database',{exact:true})).toBeVisible();
 await expect(row(page,'editor').getByText('no database',{exact:true})).toHaveCount(0);

 // Ticking every database one by one is a list; it is not "all databases".
 await box(page,'editor','research').check();
 await box(page,'editor','system').check();
 await expect(box(page,'editor','all databases')).not.toBeChecked();
 await box(page,'viewer','all databases').check();
 await expect(row(page,'viewer').getByText('no database',{exact:true})).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByText('Database access saved.')).toBeVisible();
 expect(state.roleDatabaseSaves).toEqual([{mappings:[
  {role:'admin',databases:['*']},{role:'editor',databases:['catalog','research','system']},{role:'viewer',databases:['*']},
 ]}]);

 // Taking the last database, or "all", leaves none, never everything.
 await box(page,'viewer','all databases').uncheck();
 for(const name of ['catalog','research','system'])await box(page,'editor',name).uncheck();
 await expect(row(page,'editor').getByText('no database',{exact:true})).toBeVisible();
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect.poll(()=>state.roleDatabaseSaves.length).toBe(2);
 expect(state.roleDatabaseSaves[1].mappings.slice(1)).toEqual([{role:'editor',databases:[]},{role:'viewer',databases:[]}]);
});

test('a saved grant outside the catalog stays visible until explicitly removed',async({page})=>{
 const state=await fixture(page);
 state.roleDatabases=[{role:'admin',databases:['*']},{role:'editor',databases:['catalog','later']},{role:'viewer',databases:[]}];
 await page.goto('/security/database-access');
 await box(page,'editor','catalog').uncheck();
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect.poll(()=>state.roleDatabaseSaves.length).toBe(1);
 state.roleDatabases=state.roleDatabaseSaves[0].mappings;
 expect(state.roleDatabases[1].databases).toEqual(['later']);
 await page.reload();
 await expect(box(page,'editor','later')).toBeChecked();
 await box(page,'editor','later').click();
 await expect(box(page,'editor','later')).toHaveCount(0);
 await expect(row(page,'editor').getByText('no database',{exact:true})).toBeVisible();
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect.poll(()=>state.roleDatabaseSaves.length).toBe(2);
 expect(state.roleDatabaseSaves[1].mappings[1].databases).toEqual([]);
});

test('a new user gets no role that nobody ticked',async({page})=>{
 const state=await fixture(page);
 await page.goto('/security/admin/new');
 for(const role of ['admin','editor','viewer'])await expect(page.getByRole('checkbox',{name:role,exact:true})).not.toBeChecked();
 await expect(page.getByText('Without a role this user opens no database.')).toBeVisible();
 await page.getByRole('textbox',{name:'Username',exact:true}).fill('newcomer');
 await page.getByRole('textbox',{name:'Password',exact:true}).fill('a long password');
 await page.getByRole('button',{name:'Create User',exact:true}).click();
 await expect(page.getByText('no role, opens no database')).toBeVisible();
 expect(state.users.at(-1)).toMatchObject({username:'newcomer',roles:[]});
});
