"""
Pre-processing of MOVES output data
"""

import yaml
import pandas as pd
import numpy as np
from pathlib import Path
import re

auth = False
PROCESS_VERSION = "1.1"
parent_path = Path(__file__).parent
data_path =  parent_path / 'data'

## Read in MOVES data

groupby_cols = ['year',
                'source_type',
                'fuel',
                'pollutant',
                'payload', # units are short tons
                ]

activity_cols = ['inventory', # units are kg (or mmbtu for energy)
                 'activity', # units are km
                 ]

file = '20241211_flcac_mhd_emission_factors'
## Check Teams (Task 3 Transportation Datasets / MOVES) for the latest file
df_orig = pd.read_csv(data_path / f'{file}.csv', thousands=',')

with open(data_path / "moves_inputs.yaml", "r", encoding='utf-8') as file:
    moves_inputs = yaml.safe_load(file)

SHORT_TON_to_metric_tonne = 0.907185
energy_flow = moves_inputs['EnergyFlow']

#%%
with open(data_path / "moves_regions.yaml", "r", encoding='utf-8') as file:
    regions = yaml.safe_load(file)
    region_dict = {state: region for region, l in regions.items() for state in l['states']}
    elec_grid = {region: {'Name': v['electricity'],
                          'UUID': v['UUID']} for region, v in regions.items()}

df = (df_orig
      .assign(region = lambda x: x['state'].map(region_dict)))

df = (pd.concat([
        df
          .drop(columns=['emission_factor', 'energy_units', 'ef_units'], errors='ignore')
          .drop(columns=['state', 'region'], errors='ignore')
          .groupby(groupby_cols)
          .agg('sum')
          .assign(region = 'US')
          .reset_index(),
        # ^ first chunk is aggregating all states
        df
          .drop(columns=['emission_factor', 'energy_units', 'ef_units'], errors='ignore')
          .drop(columns=['state'], errors='ignore')
          .groupby(groupby_cols + ['region'])
          .agg('sum')
          .reset_index()],
        # ^ second chunk aggregates by region
        ignore_index=True)
      .assign(EF = lambda x: x['inventory'] / (x['activity'] * x['payload'] *
                                               SHORT_TON_to_metric_tonne))
      .assign(Unit = lambda x: np.where(
          x['pollutant'] == energy_flow, 'btu', 'kg'))
      .assign(EF = lambda x: np.where(
          x['pollutant'] == energy_flow, x['EF'] * 1000000, x['EF']))
          # convert mmbtu to btu
      .assign(Context = 'air')
      .assign(description = lambda x:
              np.select([x['pollutant'].str.contains('Brakewear'),
                         x['pollutant'].str.contains('Tirewear'),
                         x['pollutant'].str.contains('Exhaust')],
                        ['Brakeware', 'Tireware', 'Exhaust'], default=''))
          ## ^ add custom description for select flows
      )

#%% Align elementary flows with FEDEFL
from esupy.mapping import apply_flow_mapping
from esupy.util import make_uuid

kwargs = {}
kwargs['material_crosswalk'] = (data_path /
                                'MOVES_fedefl_flow_mapping.csv')
## ^^ hack to pass a local mapping file

mapped_df = apply_flow_mapping(
    df=df, source=None, flow_type='ELEMENTARY_FLOW',
    keep_unmapped_rows=True, ignore_source_name=True,
    field_dict = {
        'SourceName': '',
        'FlowableName': 'pollutant',
        'FlowableUnit': 'Unit',
        'FlowableContext': 'Context',
        'FlowableQuantity': 'EF',
        'UUID': 'FlowUUID'},
    **kwargs
    )

df = (mapped_df.reset_index(drop=True)
      .rename(columns={'pollutant': 'FlowName',
                       'EF': 'amount',
                       'Unit': 'unit'})
      .query('activity > 0')
      )

df = df.query('FlowName != "Water"') # Drop water emissions, all values are 0.

# Split gross Atmospheric CO2 into FEDEFL fossil vs biogenic by fuel fossilFraction
from co2_split import split_co2_by_fossil_fraction
df = split_co2_by_fossil_fraction(
    df,
    data_path / 'MOVES_fuel_fossil_fraction.csv',
    data_path / 'MOVES_fedefl_flow_mapping.csv')

#%% Update the reference_flow_var for each process
def remove_parentheses_substring(text):
    # Remove the substring within parentheses
    cleaned_text = re.sub(r'\(.*?\)', '', text)
    # Remove any extra spaces
    cleaned_text = ' '.join(cleaned_text.split())
    return cleaned_text

def fix_e85(text):
    return text.replace('e85', 'E85')

# Grab dataset of exisiting UUIDs for processes and technosphere flows to replace
# those that already exist on the commons instead of creating new, where possible
on_road_uuids = pd.read_csv(data_path / 'on_road_uuids.csv')
flow_uuids = (on_road_uuids
              .filter(['FlowName', 'flow_uuid']).drop_duplicates()
              .dropna()
              .set_index('FlowName')['flow_uuid'].to_dict()
              )
process_uuids = (on_road_uuids
                 .filter(['ProcessName', 'process_uuid']).drop_duplicates()
                 .dropna()
                 .set_index('ProcessName')['process_uuid'].to_dict()
                 )
creation_dates = (on_road_uuids
                  .filter(['process_uuid', 'creation_date']).dropna()
                  .set_index('process_uuid')['creation_date'].to_dict()
                  )

df_olca = pd.concat([df,
                     (df[['year', 'source_type', 'fuel', 'payload', 'region']]
                      .drop_duplicates()
                      .assign(reference = True)
                      .assign(IsInput = False)
                      .assign(amount = 1)
                      .assign(FlowName = 'reference_flow_var')
                      .assign(description = '')
                      )], ignore_index=True)
# Update syntax for transport types
df_olca['source_type'] = df_olca['source_type'].map(moves_inputs['tech_flows'])

cond1 = df_olca['FlowName'] == 'reference_flow_var'
cond2 = df_olca['FlowName'] == energy_flow
# Published USLCI naming differs slightly between flows and processes:
# flow    'Transport; combination truck, long-haul; diesel powered'
# process 'Transport, combination truck; long-haul; diesel powered[; <region>]'
name_body = (df_olca['source_type'] + '; '
             + (df_olca['fuel'].str.lower()
                               .apply(remove_parentheses_substring)
                               .apply(fix_e85))
             + ' powered')
ref_name = 'Transport; ' + name_body
proc_name = 'Transport, ' + name_body.str.replace(',', ';')
df_olca = (df_olca
           .assign(ProcessName = lambda x: np.where(
               x['region'] == 'US', proc_name, proc_name + '; ' + x['region']))
           .assign(ProcessCategory = moves_inputs.get('ProcessContext'))
           .assign(ProcessID = lambda x: x['ProcessName'].map(process_uuids)
                   .fillna(x['ProcessName'].apply(make_uuid)))
           # ^^ assign these UUIDs to be based on dict from exisiting USLCI first
           .assign(reference = np.where(cond1, True, False))
           .assign(IsInput = np.where(cond2, True, False))
           .assign(FlowType = np.where(cond1 | cond2, 'PRODUCT_FLOW',
                   'ELEMENTARY_FLOW'))
           .assign(unit = np.where(cond1, 't*km', df_olca['unit']))
           .assign(FlowName = lambda x: np.where(cond1, ref_name, x['FlowName']))
           .assign(Context = np.where(cond1, moves_inputs['FlowContext'],
                   df_olca['Context']))
           .assign(FlowUUID = lambda x: np.where(cond1,
                   x['FlowName'].map(flow_uuids).fillna(
                       x.apply(lambda z: make_uuid(z['FlowName'], z['Context']), axis=1)),
                   x['FlowUUID']))
           # ^^ assign these UUIDs to be based on dict from exisiting USLCI
           # For fuel values assign fuel as the FlowName
           .assign(FlowName = lambda x: np.where(cond2, x['fuel'], x['FlowName']))
           .assign(location = lambda x: np.where(
               x['region'] == 'US', 'US', None))
           # ^ assign location only for full U.S. process
           )

new_processes = sorted(set(df_olca['ProcessName']) - set(process_uuids))
if new_processes:
    print(f'WARNING: {len(new_processes)} processes not in on_road_uuids.csv '
          f'will get new UUIDs, e.g. {new_processes[0]}')


#%% Update the fuel_type_var for each process
from flcac_utils.mapping import prepare_tech_flow_mappings

## Identify mappings for technosphere flows (fuel inputs)
fuel_df = pd.read_csv(data_path / 'MOVES_fuel_mapping.csv')

fuel_dict, flow_objs, provider_dict = prepare_tech_flow_mappings(fuel_df, auth=auth)

#%% apply mappings
from flcac_utils.mapping import apply_tech_flow_mapping, create_bridge_processes

df_olca = apply_tech_flow_mapping(df_olca.rename(columns={'FlowName':'name'}),
                                  fuel_dict, flow_objs, provider_dict)

df_bridge = create_bridge_processes(df_olca, fuel_dict, flow_objs)

# HOT FIX to maintain original UUID prior to name/category adjustment for proxies
df_bridge = (df_bridge
             .assign(ProcessID = lambda x: np.where(
                 x['ProcessName'] == "Ethanol, 85%, disepensed, at pump - PROXY",
                 '10d44fc8-3120-326c-b57b-531ce9f43013',
                 x['ProcessID']))
             )
df_olca = (df_olca
           .assign(default_provider = lambda x: np.where(
               x['default_provider_process'] == "Ethanol, 85%, disepensed, at pump - PROXY",
               '10d44fc8-3120-326c-b57b-531ce9f43013',
               x['default_provider']))
           )

# Assign regional USLCI electricity bridge processes as default providers
df_olca = (df_olca
           .assign(default_provider_process = lambda x: np.where(
               x['FlowName'] == 'Electricity, AC, 120 V',
               x['region'].map({k: 'Electricity Bridge; at user; consumption mix - ' +
                                v['Name'] + '; USLCI to US Electricity Baseline'
                                for k, v in elec_grid.items()}),
               x['default_provider_process']))
           .assign(default_provider = lambda x: np.where(
               x['FlowName'] == 'Electricity, AC, 120 V',
               x['region'].map({k: v['UUID'] for k, v in elec_grid.items()}),
               x['default_provider']))
           )

df_olca = (df_olca
           .query('not(FlowUUID.isna())')
           .drop(columns=['bridge'], errors='ignore')
           )
# np.where above can leave string 'nan' on reference flows
df_olca['default_provider'] = df_olca['default_provider'].replace(
    ['nan', 'None', ''], np.nan)
df_olca.loc[df_olca['reference'] == True, 'default_provider'] = np.nan

#%% Link combination trucks to vehicle materials (processing_vehicle_infra.py)
with open(data_path / 'vehicle_infra_inputs.yaml', encoding='utf-8') as f:
    infra_inputs = yaml.safe_load(f)
infra_class = moves_inputs['VehicleInfra']['source_type_to_class']

def infra_process_name(source_type, fuel):
    powertrain = infra_inputs['fuel_to_powertrain'][
        remove_parentheses_substring(fuel.lower())]
    return infra_inputs['NamePattern'].format(
        class_label=infra_class[source_type],
        powertrain_label=infra_inputs['powertrains'][powertrain]['label'])

def lifetime_km(source_type):
    vmt = infra_inputs['vehicle_classes'][infra_class[source_type]]['lifetime_vmt_mi']
    return vmt * infra_inputs['MI_TO_KM']

df_infra = (df_olca
            .query('reference == True and source_type in @infra_class')
            .filter(['year', 'source_type', 'fuel', 'payload', 'region',
                     'ProcessName', 'ProcessCategory', 'ProcessID', 'location'])
            .assign(FlowName = lambda x: [infra_process_name(s, f) for s, f
                                          in zip(x['source_type'], x['fuel'])])
            .assign(Context = infra_inputs['FlowContext'])
            .assign(FlowUUID = lambda x: [make_uuid(n, infra_inputs['FlowContext'])
                                          for n in x['FlowName']])
            .assign(FlowType = 'PRODUCT_FLOW')
            .assign(IsInput = True)
            .assign(reference = False)
            .assign(unit = infra_inputs['ProductUnit'])
            # vehicles per t*km: one vehicle over its lifetime distance x payload
            .assign(amount = lambda x: 1 / (x['source_type'].map(lifetime_km)
                                            * x['payload'] * SHORT_TON_to_metric_tonne))
            .assign(description = moves_inputs['VehicleInfra']['description'])
            .assign(default_provider_process = lambda x: x['FlowName'])
            .assign(default_provider = lambda x: x['FlowName'].apply(make_uuid))
            )
df_olca = pd.concat([df_olca, df_infra], ignore_index=True)
# df_olca.to_csv(parent_path /'moves_processed_output.csv', index=False)

from flcac_utils.generate_processes import build_flow_dict
flows, new_flows = build_flow_dict(
    pd.concat([df_olca, df_bridge], ignore_index=True))
# pass bridge processes too to ensure those flows get created

# replace newly created flows with those pulled via API
api_flows = {flow.id: flow for k, flow in flow_objs.items()}
if not(flows.keys() | api_flows.keys()) == flows.keys():
    print('Warning, some flows not consistent')
else:
    flows.update(api_flows)

#%% Assign exchange dqi
from flcac_utils.util import format_dqi_score, increment_dqi_value
df_olca['exchange_dqi'] = format_dqi_score(moves_inputs['DQI']['Flow'])
# drop DQI entry for reference flow
df_olca['exchange_dqi'] = np.where(df_olca['reference'] == True,
                                    '', df_olca['exchange_dqi'])
df_olca.loc[df_olca['FlowUUID'].isin(df_infra['FlowUUID']), 'exchange_dqi'] = (
    format_dqi_score(moves_inputs['VehicleInfra']['Flow']))

#%% prepare metadata
from flcac_utils.generate_processes import build_location_dict
from flcac_utils.util import assign_year_to_meta, \
    extract_actors_from_process_meta, extract_dqsystems,\
    extract_sources_from_process_meta, generate_locations_from_exchange_df

with open(data_path / 'MOVES_onroad_process_metadata.yaml', encoding='utf-8') as f:
    process_meta = yaml.safe_load(f)

process_meta = assign_year_to_meta(process_meta, moves_inputs['Year'])
process_meta['time_description'] = (process_meta['time_description']
                                    .replace('[YEAR]', str(moves_inputs['Year']))
                                    )
(process_meta, source_objs) = extract_sources_from_process_meta(
    process_meta, bib_path = data_path / 'transport.bib')
(process_meta, actor_objs) = extract_actors_from_process_meta(process_meta)
dq_objs = extract_dqsystems(moves_inputs['DQI']['dqSystem'])
process_meta['dq_entry'] = format_dqi_score(moves_inputs['DQI']['Process'])

# prepare locations
locations = generate_locations_from_exchange_df(df_olca)
location_objs = build_location_dict(df_olca, locations)

#%% Build json file
from flcac_utils.generate_processes import \
    build_process_dict, write_objects, validate_exchange_data

validate_exchange_data(df_olca)

from exchange_ids import load_exchange_ids, assign_exchange_ids
exchange_ids = load_exchange_ids(data_path / 'on_road_exchange_ids.csv')

processes = {}
# loop through each vehicle type and region to adjust metadata before writing processes
for s in df_olca['source_type'].unique():
    _df_olca = df_olca.query('source_type == @s')
    vehicle_desc = process_meta['vehicle_descriptions'].get(
        re.sub(r'[^a-zA-Z0-9]', '_', s.replace(',','')))
    for i in _df_olca[['region', 'fuel']].drop_duplicates().itertuples(index=False):
        _process_meta = process_meta.copy()
        if i.region == 'US':
            _process_meta['geography_description'] = _process_meta.get('geography_description_US')
        _process_meta.pop('geography_description_US')
        _process_meta.pop('vehicle_descriptions')
        infra_completeness = _process_meta.pop('completeness_description_vehicle_infra')
        if s in infra_class:
            _process_meta['completeness_description'] = infra_completeness.replace(
                '[INFRA_PROCESS]', infra_process_name(s, i.fuel))
        for k, v in _process_meta.items():
            if not isinstance(v, str): continue
            v = v.replace('[VEHICLE_TYPE]', s.title())
            v = v.replace('[VEHICLE DESCRIPTION]', vehicle_desc)
            v = v.replace('[STATES]', ", ".join(regions[i.region]['states']))
            v = v.replace('[VEHICLE_CLASS]', s.split(',')[0])
            v = v.replace('[PAYLOAD]',
                      str(moves_inputs['payloads'].get(s.split(',')[0])['payload'])
                      )
            v = v.replace('[FUEL]', i.fuel)
            _process_meta[k] = v
        p_dict = build_process_dict(_df_olca.query('region == @i.region '
                                                   'and fuel == @i.fuel'),
                                    flows, meta=_process_meta,
                                       loc_objs=location_objs,
                                       source_objs=source_objs,
                                       actor_objs=actor_objs,
                                       dq_objs=dq_objs,
                                       version=PROCESS_VERSION,
                                       )
        # Keep published creation dates and exchange IDs
        for pid, p in p_dict.items():
            if pid in creation_dates:
                p.process_documentation.creation_date = creation_dates[pid]
            assign_exchange_ids(p, exchange_ids)
        processes.update(p_dict)
# build bridge processes
bridge_processes = build_process_dict(df_bridge, flows, meta=moves_inputs['Bridge'])

#%% Write to json
out_path = parent_path / 'output'
write_objects('moves', flows, new_flows, processes,
              source_objs, actor_objs, dq_objs, location_objs, bridge_processes,
              out_path = out_path)
## ^^ Import this file into an empty database with units and flow properties only
## or merge into USLCI and overwrite all existing datasets

#%% Unzip files to repo
from flcac_utils.util import extract_latest_zip

extract_latest_zip(out_path,
                   parent_path,
                   output_folder_name = Path('output') / 'moves_onroad_v1.0.0')
