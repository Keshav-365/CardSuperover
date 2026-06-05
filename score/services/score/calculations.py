# -*- coding: utf-8 -*-
"""
Created on Fri Jan 17 15:29:22 2025

@author: hurai
"""

import pandas as pd
import math
import json
from score.services.database.base import get_db_session 
from score.settings.base import DATA_TEMP_BASE_PATH
from score.services.score.config import CLOSE,OPEN,SUSPEND,NOTCREATED,SETTLED,CANCEL,WIN,LOSE,BALL,OVER,INACTIVE,INPLAY,PREMATCHINPLAY,AUTO,INNINGSSCORE, WINNERTEAM , DYNAMICLINE ,STATICLINE , executor, NUMSIMULATIONS1, NUMSIMULATIONS2, OUTCOMESCORE, LAYLINE, CARDDELIVERY, LD_STRIKE_TEAM
from score.services.score.config import  LD_MARKET_TEMPLATE, LD_DEFAULT_VALUES, LD_OVER_BALLS, LD_INNINGSSCORE_MARKETS, LD_DECK, LD_WINNER_MARKETS, LD_CARDDELIVERY_MARKETS, LD_DISTINCT_CARDS, LD_CARDS_RECEIVED, LD_LDO_RUNNERS, CARD_DISPLAY_MAP, sio, WICKETDEDUCTIONS
import os
import datetime
import time
import re
from contextlib import closing
from sqlalchemy.sql import text
import threading
from sqlalchemy.exc import SQLAlchemyError
import csv
import os
from score.services.score import common, prediction

import asyncio
import traceback
from score.services.score.player import update_player_market_status
from multiprocessing import Pool
import random
from collections import defaultdict


from concurrent.futures import ThreadPoolExecutor
_market_status_executor = ThreadPoolExecutor(max_workers=1)
_market_status_lock = threading.Lock()

def load_commentary_data(commentary_id,match_type_id,event_id,is_template,ratio_data,default_ball_faced,default_player_boundaries,default_player_runs):
    common.reset_global_data(commentary_id,match_type_id)
    set_balls_per_over(match_type_id)
    teams_data=common.get_commentary_teams(commentary_id,1)
    commentary_team,team_shortname=teams_data[0],teams_data[1]
    
    common.get_set_deck(commentary_id,commentary_team)
    common.get_set_strike_team(commentary_id,commentary_team)

    get_set_market_template(commentary_id, match_type_id, commentary_team)
    get_event_markets(commentary_id, commentary_team, commentary_id)
    
    get_totalrun_markets(commentary_id,commentary_team,match_type_id,event_id)
    
    #get_fancy_ldo_values(commentary_id, match_type_id, commentary_team)

    create_dynamic_markets(commentary_id, match_type_id, commentary_team, event_id)
    create_card_delivery_markets(commentary_id,match_type_id,commentary_team,event_id,team_shortname)


    
    calculations(commentary_id, match_type_id, commentary_team, team_shortname)

def set_balls_per_over(match_type_id):
    global LD_OVER_BALLS
    balls=common.get_balls_per_over(match_type_id)
    if balls>0:
        LD_OVER_BALLS[f"{match_type_id}"]=balls 
    else:
        LD_OVER_BALLS[f"{match_type_id}"]=6
    
def get_set_market_template(commentary_id, match_type_id, commentary_team):
    try:
        with get_db_session() as session:
            global LD_MARKET_TEMPLATE
           
            query_templates=text('SELECT tmt.* FROM "tblCommMatchTypeTemplate" tcm inner JOIN "tblMarketTemplates" tmt ON tcm."wrMarketTemplateId" = tmt."wrID" inner JOIN "tblMarketTypes" tmt1 ON tmt."wrMarketTypeId" = tmt1."wrId" inner JOIN "tblMarketTypeCategories" tmc ON tmt."wrMarketTypeCategoryId" = tmc."wrId" WHERE tcm."wrCommentaryId" = :commentary_id AND tmt."wrIsDeleted" = false and tmt."wrIsActive"=True and tmt."wrIsPython"=True')
            result_templates=session.execute(query_templates, {"commentary_id":commentary_id})
            market_template = pd.DataFrame(result_templates.fetchall(), columns=result_templates.keys())
        if not market_template.empty:
            LD_MARKET_TEMPLATE[f"{commentary_id}_{commentary_team}"]=market_template

    except SQLAlchemyError as e:
        print(f"An error occurred during the database operation: {e}")
    
def get_totalrun_markets(commentary_id,commentary_team,match_type_id,event_id):
    global LD_MARKET_TEMPLATE, LD_WINNER_MARKETS

    market_template=LD_MARKET_TEMPLATE[f"{commentary_id}_{commentary_team}"]
    if WINNERTEAM in market_template["wrMarketTypeCategoryId"].values:
        try:
            with get_db_session() as session:
                query_event_market = text('SELECT * FROM "tblEventMarkets" '
                                      'WHERE "wrCommentaryId" = :commentary_id '
                                      'AND "wrMarketTypeCategoryId" = :WINNERTEAM '
                                      'ORDER BY "wrOver" ASC')
                result_event_market = session.execute(query_event_market, {
                    "commentary_id": commentary_id,
                    "WINNERTEAM": WINNERTEAM,
                   
                })
                filtered_data = market_template[market_template["wrMarketTypeCategoryId"] == WINNERTEAM]

                event_market = pd.DataFrame(result_event_market.fetchall(), columns=result_event_market.keys())
                event_market=common.keep_columns(event_market)
                if not event_market.empty:
                    event_market = event_market.assign(
                        predefined_value=0,
                        onlyovers=0,
                        maxovers=common.get_max_overs(commentary_id),
                        minodds=0,
                        maxodds=0,
                        openvalue=0,
                        overBalls=0,
                        line=0,
                        overrate=0,
                        underrate=0,
                        backprice=0,
                        layprice=0,
                        laysize=0, 
                        backsize=0,
                        ballbyballid=0
                    )
                    event_market.loc[0, "wrIsResult"] = bool(filtered_data["wrIsDefaultSetResult"].iloc[0])
                    LD_WINNER_MARKETS[f"{commentary_id}"]=event_market
                else:
                    current_innings=common.get_current_innings(commentary_id)
                    rows_to_append=[]
                    for index, row in filtered_data.iterrows():
                            new_row = {}
                            for column in filtered_data.columns:
                                if column in event_market.columns:
                                    new_row[column] = row[column]
                                new_row["wrCommentaryId"]=commentary_id
                                new_row["wrEventRefID"]=event_id
                                new_row["wrTeamID"]=None
                                new_row["wrMarketName"]=row["wrTemplateName"]
                                new_row["wrStatus"]=INACTIVE
                                new_row["wrPredefinedValue"]=0
                                new_row["wrMarketTemplateId"]=row["wrID"]
                                new_row["wrCreate"]=row["wrCreate"]
                                new_row["wrMargin"]=row["wrMargin"]
                                new_row["wrMarketTemplateId"]=row["wrID"]
                                new_row["wrInningsID"] = current_innings
                                new_row["wrCreateType"]=AUTO
                                new_row["wrMarketTypeCategoryId"]=row["wrMarketTypeCategoryId"]
                                new_row["wrMarketTypeId"]=row["wrMarketTypeId"]
                                #new_row["maxovers"]=max_overs
                                new_row["wrDelay"]=row["wrDelay"]
                                new_row["wrCreate"]=row["wrCreate"]
                                new_row["wrCreateRefId"]=row["wrCreateRefId"]
                                new_row["wrOpenRefId"]=row["wrOpenRefId"]
                                new_row["wrActionType"]=row["wrActionType"]
                                new_row["wrAutoResultType"]=row["wrAutoResultType"]
                                new_row['wrIsActive']=row['wrIsDefaultMarketActive']
                                new_row['wrIsAllow']=row['wrIsDefaultBetAllowed']
                                new_row["wrIsSendData"]=True if bool(row["wrIsPredefineRunnerValue"]) else False,
                                new_row["wrIsResult"]=bool(row["wrIsDefaultSetResult"])
                                
                              
                            rows_to_append.append(new_row)
                     
                    if rows_to_append:
                        event_market = pd.concat([event_market, pd.DataFrame(rows_to_append)], ignore_index=True)
                    if not event_market.empty:
                        event_market=event_market.fillna(0)
                        event_market["wrIsAllow"]=1
                        event_market["wrRateSource"]=1
                        event_market = event_market.assign(
                            predefined_value=0,
                            onlyovers=0,
                            maxovers=common.get_max_overs(commentary_id),
                            minodds=0,
                            maxodds=0,
                            openvalue=0,
                            overBalls=0,
                            line=0,
                            overrate=0,
                            underrate=0,
                            backprice=0,
                            layprice=0,
                            laysize=0, 
                            backsize=0,
                            ballbyballid=0
                        )
                        event_market["wrOver"] = pd.to_numeric(event_market["wrOver"], errors='coerce')
    
                        event_market = event_market.reset_index(drop=True)
                    LD_WINNER_MARKETS[f"{commentary_id}"]=event_market
                
        
        except SQLAlchemyError as e:
            print(f"An error occurred during the database operation: {e}")
        
          
def get_event_markets(commentary_id, commentary_team, match_type_id):
    """Create or update market data based on provided parameters."""    
    try:
        global LD_MARKET_TEMPLATE
        market_template=LD_MARKET_TEMPLATE[f"{commentary_id}_{commentary_team}"]
        with get_db_session() as session:
            query_event_market = text('SELECT * FROM "tblEventMarkets" '
                                  'WHERE "wrCommentaryId" = :commentary_id '
                                  'AND "wrTeamID" = :commentary_team '
                                  'AND "wrStatus" NOT IN (:settled, :cancel) '
                                  'ORDER BY "wrOver" ASC')
            result_event_market = session.execute(query_event_market, {
                "commentary_id": commentary_id,
                "commentary_team": commentary_team,
                "settled": SETTLED,
                "cancel": CANCEL,
                
            })
            event_market = pd.DataFrame(result_event_market.fetchall(), columns=result_event_market.keys())
            event_market=common.keep_columns(event_market)
            if not event_market.empty:
                category_ids = {
                    
                    INNINGSSCORE:'LD_INNINGSSCORE_MARKETS',
                    CARDDELIVERY: 'LD_CARDDELIVERY_MARKETS'


                }
    
                for category_id, global_var_name in category_ids.items():
                    if category_id in market_template["wrMarketTypeCategoryId"].values:
                        filtered_data = event_market[event_market["wrMarketTypeCategoryId"] == category_id]
                        if not filtered_data.empty:
                            
                            globals()[global_var_name][f"{commentary_id}_{commentary_team}"] = filtered_data
                              
                    
                
                filtered_event_markets = event_market[~event_market["wrMarketTypeCategoryId"].isin(market_template["wrMarketTypeCategoryId"].values)]
                suspend_remaining_markets(commentary_id,filtered_event_markets)
                
                
    except SQLAlchemyError as e:
        print(f"An error occurred during the database operation: {e}")

def create_dynamic_markets(commentary_id,match_type_id,commentary_team,event_id):
    global LD_MARKET_TEMPLATE
    fancy_template=LD_MARKET_TEMPLATE[f"{commentary_id}_{commentary_team}"]
    max_overs=common.get_max_overs(commentary_id)
    current_innings=common.get_current_innings(commentary_id)
    
    category_ids = {
        INNINGSSCORE: 'LD_INNINGSSCORE_MARKETS'       
    }
    for category_id, global_var_name in category_ids.items():
        global_dict = globals()[global_var_name]
        key = f"{commentary_id}_{commentary_team}"
        column_names=common.get_column_names("tblEventMarkets")
        rows_to_append = []
        if key not in global_dict:
            event_market=pd.DataFrame(columns=column_names)
        else:
            event_market=globals()[global_var_name][f"{commentary_id}_{commentary_team}"] 
        for index, row in fancy_template.iterrows():
            if not row["wrIsPredefineMarket"] and row["wrTemplateType"] in (INPLAY,PREMATCHINPLAY) and category_id==row["wrMarketTypeCategoryId"] and row["wrID"] not in event_market["wrMarketTemplateId"].values:
                new_row = {}
                for column in fancy_template.columns:
                    if column in event_market.columns:
                        new_row[column] = row[column]
                    new_row["wrCommentaryId"]=commentary_id
                    new_row["wrEventRefID"]=event_id
                    new_row["wrTeamID"]=commentary_team
                    new_row["wrMarketName"]=row["wrTemplateName"]
                    new_row["wrStatus"]=INACTIVE
                    new_row["wrPredefinedValue"]=0
                    new_row["wrMarketTemplateId"]=row["wrID"]
                    new_row["wrCreate"]=row["wrCreate"]
                    new_row["wrMargin"]=row["wrMargin"]
                    new_row["wrMarketTemplateId"]=row["wrID"]
                    new_row["wrInningsID"] = current_innings
                    new_row["wrCreateType"]=AUTO
                    new_row["wrMarketTypeCategoryId"]=row["wrMarketTypeCategoryId"]
                    new_row["wrMarketTypeId"]=row["wrMarketTypeId"]
                    new_row["maxovers"]=max_overs
                    new_row["wrDelay"]=row["wrDelay"]
                    new_row["wrCreate"]=row["wrCreate"]
                    new_row["wrCreateRefId"]=row["wrCreateRefId"]
                    new_row["wrOpenRefId"]=row["wrOpenRefId"]
                    new_row["wrActionType"]=row["wrActionType"]
                    new_row["wrAutoResultType"]=row["wrAutoResultType"]
                    new_row['wrIsActive']=row['wrIsDefaultMarketActive']
                    new_row['wrIsAllow']=row['wrIsDefaultBetAllowed']
                    new_row["wrIsSendData"]=True if bool(row["wrIsPredefineRunnerValue"]) else False,
                    new_row["wrIsResult"]=bool(row["wrIsDefaultSetResult"])
                    
                  
                rows_to_append.append(new_row)
         
        if rows_to_append:
            event_market = pd.concat([event_market, pd.DataFrame(rows_to_append)], ignore_index=True)
        event_market=common.keep_columns(event_market)
        if not event_market.empty:
            event_market=event_market.fillna(0)
            event_market["wrIsAllow"]=1
            event_market["wrRateSource"]=1
            event_market = event_market.assign(
                predefined_value=0,
                onlyovers=0,
                maxovers=common.get_max_overs(commentary_id),
                minodds=0,
                maxodds=0,
                openvalue=0,
                overBalls=0,
                line=0,
                overrate=0,
                underrate=0,
                backprice=0,
                layprice=0,
                laysize=0, 
                backsize=0,
                ballbyballid=0
            )
            event_market["wrOver"] = pd.to_numeric(event_market["wrOver"], errors='coerce')

            event_market=event_market.sort_values(by="wrOver")
            event_market = event_market.reset_index(drop=True)

        globals()[global_var_name][f"{commentary_id}_{commentary_team}"] =event_market
     
        
def create_card_delivery_markets(commentary_id,match_type_id,commentary_team,event_id,team_shortname):
    global LD_MARKET_TEMPLATE, LD_CARDDELIVERY_MARKETS
    market_template=LD_MARKET_TEMPLATE[f"{commentary_id}_{commentary_team}"]
    max_overs=common.get_max_overs(commentary_id)
    category_ids = {
        CARDDELIVERY: 'LD_CARDDELIVERY_MARKETS'
    }
    for category_id, global_var_name in category_ids.items():
        print("the category id is ", global_var_name)
        global_dict = globals()[global_var_name]
        key = f"{commentary_id}_{commentary_team}"
        column_names=common.get_column_names("tblEventMarkets")
        if key not in global_dict:
            event_market=pd.DataFrame(columns=column_names)
        else:
            event_market=global_dict[key] 
     
        filtered_template=market_template[market_template['wrMarketTypeCategoryId'] == category_id]
        print("the market template is",filtered_template )
        if not filtered_template.empty:
            card_delivery_template = filtered_template.iloc[-1]
            
            balls_per_over=common.get_balls_per_over(match_type_id)
            card_delivery_template["wrBeforeAutoClose"] = pd.to_numeric(card_delivery_template["wrBeforeAutoClose"], errors='coerce')
            card_delivery_template["wrBeforeAutoSuspend"] = pd.to_numeric(card_delivery_template["wrBeforeAutoSuspend"], errors='coerce')
            card_delivery_template["wrCreate"] = pd.to_numeric(card_delivery_template["wrCreate"], errors='coerce')
            card_delivery_template["wrAutoOpen"] = pd.to_numeric(card_delivery_template["wrAutoOpen"], errors='coerce')
            card_delivery_template["wrOver"] = pd.to_numeric(card_delivery_template["wrOver"], errors='coerce')
            result_df = pd.DataFrame()
            template_name=card_delivery_template["wrTemplateName"]
            autoclose=card_delivery_template["wrBeforeAutoClose"]
            autosuspend=card_delivery_template["wrBeforeAutoSuspend"]
            autocreate=card_delivery_template["wrCreate"]
            autoopen=card_delivery_template["wrAutoOpen"]
            how_many_open_markets=int(card_delivery_template["wrHowManyOpenMarkets"])
            
            
            notincludedover =[]

            if card_delivery_template["wrNotIncludedOver"] not in (None, ""):
                
                notincludedover = [int(x) for x in card_delivery_template["wrNotIncludedOver"].split(',')]
            for over in range(1, (max_overs*balls_per_over)+1):
                if over not in notincludedover:
                    card_delivery_template["wrOver"]= over/10
                    
                    name=template_name.replace("{ball}", str(over/10))
                    name=name.replace("{team}", str(team_shortname))
                    card_delivery_template["wrTemplateName"]= name
                    card_delivery_template["wrTemplateName"]= name

                    card_delivery_template["wrBeforeAutoClose"] =  (over+ (autoclose-autoopen))/10

                    card_delivery_template["wrBeforeAutoSuspend"] =  (over+ (autosuspend-autoopen))/10
                    
                    #if over==1:
                        
                    card_delivery_template["wrCreate"] =  (over-autoopen)/10
                    card_delivery_template["wrAutoOpen"] =  (over-autocreate)/10
                   # else:
                        
                   #     card_delivery_template["wrCreate"] =  nextcreate
                   #     card_delivery_template["wrAutoOpen"] =  nextopen
                    
                    # no_of_markets_created+=1
                    # if no_of_markets_created==how_many_open_markets:
                    #     no_of_markets_created=1
                        
                        
                    #     nextcreate=int(nextaddmarket)+(autocreate/10)
                    #     nextopen=int(nextaddmarket)+(autoopen/10)
                    #     nextaddmarket+=1
                    result_df = pd.concat([result_df, pd.DataFrame([card_delivery_template])], ignore_index=True)
                    print("market name is ", card_delivery_template["wrTemplateName"])
                    print("market create is ", card_delivery_template["wrCreate"])
                    print("market close is ", card_delivery_template["wrBeforeAutoClose"])

                
                    
            rows_to_append = []
            current_innings = common.get_current_innings(commentary_id)
            print("the delivery markets are ",result_df)
            for index, row in result_df.iterrows():
                # Check if the row should be appended
                new_row = {column: row[column] for column in column_names if column in result_df.columns}
                
                # Add additional fields
                new_row.update({
                    "wrCommentaryId": commentary_id,
                    "wrEventRefID": event_id,
                    "wrTeamID": commentary_team,
                    "wrMarketName": row["wrTemplateName"],
                    "wrStatus": INACTIVE,
                    "wrPredefinedValue": 0,
                    "wrMarketTemplateId": row["wrID"],
                    "wrInningsID": current_innings,
                    "wrCreateType": AUTO,
                    "wrMarketTypeCategoryId": row["wrMarketTypeCategoryId"],
                    "wrMarketTypeId": row["wrMarketTypeId"],
                    "maxovers": max_overs,
                    "wrDelay": row["wrDelay"],
                    "wrCreate": row["wrCreate"],
                    "wrCreateRefId": row["wrCreateRefId"],
                    "wrOpenRefId": row["wrOpenRefId"],
                    "wrActionType": row["wrActionType"],
                    "wrAutoResultType": row["wrAutoResultType"],
                    "wrIsActive": row["wrIsDefaultMarketActive"],
                    "wrIsAllow": row["wrIsDefaultBetAllowed"],
                    "wrIsSendData": True if bool(row["wrIsPredefineRunnerValue"]) else False,
                    "wrLineRatio": 1,
                    "wrIsResult":bool(row["wrIsDefaultSetResult"])
                })
                rows_to_append.append(new_row)
            
            # Convert to DataFrame
            if rows_to_append:
                all_card_delivery_markets = pd.DataFrame(rows_to_append).fillna(0)
                #all_only_over_markets["wrIsAllow"]=1
                all_card_delivery_markets["wrRateSource"]=1
                for col in event_market.columns:
                    if col not in all_card_delivery_markets.columns:
                        all_card_delivery_markets[col] = 0
                # Add additional fields
                all_card_delivery_markets = all_card_delivery_markets.assign(
                    predefined_value=0,
                    onlyovers=0,
                    maxovers=common.get_max_overs(commentary_id),
                    minodds=0,
                    maxodds=0,
                    openvalue=0,
                    overBalls=0,
                    line=0,
                    overrate=0,
                    underrate=0,
                    backprice=0,
                    layprice=0,
                    laysize=0, 
                    backsize=0,
                    ballbyballid=0
                )
                event_market=common.keep_columns(event_market)
                # Sort and print final length
                if not event_market.empty:
                    for index, row in event_market.iterrows():
                        # Find the corresponding rows in the new DataFrame

                        matching_indices = all_card_delivery_markets[all_card_delivery_markets["wrOver"] == row["wrOver"]].index
                        # Update all matching rows with the existing row's values
                        for idx in matching_indices:
                            for column in all_card_delivery_markets.columns:
                                if column in row:
                                    value = row[column]
                                    
                                    # Convert Timestamp to string if it's a datetime object
                                    if isinstance(value, pd.Timestamp):
                                        if pd.isna(value):  # Check for NaT
                                            value = None  # You can also choose to set it to a default string if needed
                                        else:
                                            value = value.strftime("%Y-%m-%d %H:%M:%S.%f+00")  # Convert Timestamp to string
        
                                    
                                    all_card_delivery_markets.at[idx, column] = value
                all_card_delivery_markets = all_card_delivery_markets.sort_values(by="wrOver")
                
                globals()[global_var_name][key] =all_card_delivery_markets

def get_fancy_ldo_values(commentary_id, match_type_id, commentary_team):
    global LD_LDO_RUNNERS
    market_template = LD_MARKET_TEMPLATE[f"{commentary_id}_{commentary_team}"]
    delivery_market_runners = []

    query1 = text('SELECT * FROM "tblMarketTemplateRunners" WHERE "wrMarketTemplateId"=:template_id AND "wrIsDeleted"=False')

    with get_db_session() as session:
        for index, row in market_template.iterrows():
            if row["wrMarketTypeCategoryId"] ==CARDDELIVERY:
                try:
                    delivery_market_template = pd.read_sql_query(
                        query1, 
                        session.bind, 
                        params={"template_id": row["wrID"]}
                    )
                    delivery_market_runners.append(delivery_market_template)
                except SQLAlchemyError as e:
                    print(f"Database query failed: {e}")

    if len(delivery_market_runners) > 0:
        concatenated_df = pd.concat(delivery_market_runners, ignore_index=True)
        concatenated_df["eventmarketid"] = 0
        LD_LDO_RUNNERS[f"{commentary_id}_{commentary_team}"]=concatenated_df     

def calculations(commentary_id, match_type_id, commentary_team, team_shortname):
    global  LD_LDO_RUNNERS
    category_ids = {
        
        WINNERTEAM:'LD_WINNER_MARKETS',
        INNINGSSCORE: 'LD_INNINGSSCORE_MARKETS',
        CARDDELIVERY:'LD_CARDDELIVERY_MARKETS',



    }
    with get_db_session() as session:
        query = text('SELECT "wrID", "wrData" FROM "tblEventMarkets" WHERE "wrCommentaryId"=:commentary_id AND "wrTeamID"=:commentary_team ')
        wrdata = pd.read_sql_query(query, session.bind, 
                                                 params={"commentary_id":commentary_id, "commentary_team":commentary_team})
    for category_id, global_var_name in category_ids.items():
        global_dict = globals()[global_var_name]
        key=""
        if category_id==WINNERTEAM:
            key = f"{commentary_id}"
        else:
            key = f"{commentary_id}_{commentary_team}"

        column_names=common.get_column_names("tblEventMarkets")
        if key in global_dict:
            
            event_market=globals()[global_var_name][key] 
            for index,row in event_market.iterrows():
                
                if row["wrMarketTypeCategoryId"] == INNINGSSCORE:
                    words = row["wrMarketName"].split()
                    if team_shortname not in words:
                        row["wrMarketName"] += f" - {team_shortname}"
                        event_market.loc[index] = row

                
                
                filtered_df = wrdata[wrdata['wrID'] == row["wrID"]]
                if(len(filtered_df)>0):
                    row["wrData"]=filtered_df["wrData"].iloc[-1]
                if row["wrLineRatio"] == 0:
                    row["wrLineRatio"] = 1
                    event_market.loc[index] = row
                    
                
                event_market.loc[index] = row

                event_market.at[index, "beforeAutoCloseBalls"] = common.overs_to_balls(float(row["wrBeforeAutoClose"]), match_type_id)
                event_market.at[index, "beforeAutoSuspendBalls"] = common.overs_to_balls(float(row["wrBeforeAutoSuspend"]), match_type_id)
                event_market.at[index, "autoOpenBalls"] = common.overs_to_balls(float(row["wrAutoOpen"]), match_type_id)
                event_market.at[index, 'overBalls'] = common.overs_to_balls(float(row['wrOver']), match_type_id)
                event_market.at[index, 'createBalls'] = common.overs_to_balls(float(row['wrCreate']), match_type_id)
                if not "wrOpenTime" in event_market.columns.tolist():
                    event_market=event_market.assign(
                        wrOpenTime=0
                        )
                row = event_market.loc[index]
                
                total_balls = row["overBalls"]
               
                if row["wrMarketTypeCategoryId"] ==CARDDELIVERY:
                    if row["wrPredefinedValue"] == 0:
                        row["wrPredefinedValue"] = 0
                        event_market.loc[index] = row
                if row["wrStatus"] in (INACTIVE, NOTCREATED):

                    current_balls, current_wickets = common.get_current_balls(
                        commentary_id,
                        commentary_team,
                        match_type_id
                    )

                    # Auto-create and open market
                    if row["createBalls"] == 0 and (
                        current_balls == 0 or
                        current_balls < row["overBalls"] + row["wrAutoResultafterBall"]
                    ):
                        open_close_market(row, current_balls, current_wickets)

                        row["wrOpenTime"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f+00")

                        row["wrID"] = insert_markets_to_db(
                            row,
                            0,
                            0,
                            False,
                            commentary_id,
                            match_type_id,
                            commentary_team,
                            0
                            
                        )

                        event_market.loc[index] = row

                    # If over already completed before restart → mark settled
                    elif current_balls >= row["overBalls"] + row["wrAutoResultafterBall"]:
                        row["wrStatus"] = SETTLED
                        event_market.loc[index] = row
        
            globals()[global_var_name][key] =event_market
                



def open_close_market(market,balls,total_wicket):
    before_auto_close=int(market["beforeAutoCloseBalls"])
    before_auto_suspend=int(market["beforeAutoSuspendBalls"])
    auto_open=int(market["autoOpenBalls"])
    is_update=False
    print("market name is "+market["wrMarketName"],before_auto_close)
    if total_wicket is not None:

        if(total_wicket >= market["wrAfterWicketAutoSuspend"] and market["wrAfterWicketAutoSuspend"]>0):
            market["wrStatus"]=CLOSE
            market["wrCloseTime"]=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f+00")
            is_update=True
        else:
            if(balls>=before_auto_close and before_auto_close!=before_auto_suspend and market["wrStatus"]!=SETTLED):
                market["wrStatus"]=CLOSE
                market["wrCloseTime"]=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f+00")
                is_update=True
            elif(balls>=auto_open and market["wrStatus"] not in (CLOSE,OPEN) and balls<before_auto_close):
                market["wrStatus"]=OPEN
                market["wrOpenTime"]=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f+00")
                is_update=True

            elif(balls>=before_auto_close and before_auto_close==before_auto_suspend and market["wrStatus"]!=SETTLED):
                print("going to close the market ", market["wrMarketName"])
                market["wrStatus"]=CLOSE
                market["wrCloseTime"]=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f+00")
                is_update=True
            elif(before_auto_suspend==balls and before_auto_close!=before_auto_suspend):
                market["wrStatus"]=SUSPEND
                is_update=True

                
                
    return market,is_update  


#def insert_markets_to_db(market, balls, total_wicket, is_only, commentary_id, match_type_id, commentary_team):
#    return asyncio.run(insert_markets(market, balls, total_wicket, is_only, commentary_id, match_type_id, commentary_team))

def insert_markets_to_db(market, balls, total_wicket, is_only, commentary_id, match_type_id, commentary_team, current_score,session_markets=pd.DataFrame(),iplData=pd.DataFrame()):
    global LD_DECK, LD_DISTINCT_CARDS, CARD_DISPLAY_MAP
    
    key = f"{commentary_id}_{commentary_team}"
    if key in LD_DECK:
        with get_db_session() as session:
            # Start a transaction explicitly
            transaction = session.begin()
            try:
                if market["wrTemplateType"] in (INPLAY, PREMATCHINPLAY):
                    overs = 0
                    print("before going to insert market ", market["wrMarketName"])
                    if (market["wrAfterWicketNotCreated"]>0 and total_wicket is not None and total_wicket < market["wrAfterWicketNotCreated"]) or (market["wrAfterWicketNotCreated"]==0 and total_wicket is not None):                
                        # Check for existing record
                        print("inside to insert market ", market["wrMarketName"])

                        
                        query = text('SELECT "wrID" FROM "tblEventMarkets" WHERE "wrCommentaryId"=:commentary_id AND "wrMarketTypeCategoryId"=:market_type_category_id AND "wrTeamID"=:team_id AND "wrOver"= :overs')
                        
                        params = {
                                'commentary_id': int(market["wrCommentaryId"]),
                                'market_type_category_id': int(market["wrMarketTypeCategoryId"]),
                            }
                            
                            # Add additional parameters if they are needed
                        params['team_id'] = int(market["wrTeamID"])
                        params['overs'] = float(market["wrOver"])
                        result = session.execute(query, params)
                        
                        if_record_exist = result.fetchall()
                        
                        if len(if_record_exist) == 0:
                            # Insert into database
                            #query1 = text('INSERT INTO "tblEventMarkets" ("wrCommentaryId", "wrEventRefID", "wrTeamID", "wrInningsID", "wrMarketName", "wrStatus", "wrIsPredefineMarket", "wrTemplateType", "wrIsOver", "wrOver", "wrIsPlayer", "wrIsAutoCancel", "wrAutoOpenType", "wrAutoOpen", "wrAutoCloseType", "wrBeforeAutoClose", "wrAutoSuspendType", "wrBeforeAutoSuspend", "wrIsBallStart", "wrIsAutoResultSet", "wrAutoResultafterBall", "wrAfterWicketAutoSuspend", "wrAfterWicketNotCreated", "wrIsActive", "wrMarketTemplateId", "wrMargin", "wrCreateType", "wrMarketTypeCategoryId", "wrMarketTypeId", "wrRateSource", "wrPredefinedValue", "wrDelay", "wrCreate", "wrCreateRefId", "wrOpenRefId", "wrActionType", "wrAutoResultType", "wrIsSendData", "wrIsAllow", "wrLineType", "wrDefaultBackSize", "wrDefaultLaySize", "wrDefaultIsSendData", "wrRateDiff") VALUES (:commentary_id, :event_ref_id, :team_id, :innings_id, :market_name, :status, :is_predefine_market, :template_type, :is_over, :over, :is_player, :is_auto_cancel, :auto_open_type, :auto_open, :auto_close_type, :before_auto_close, :auto_suspend_type, :before_auto_suspend, :is_ball_start, :is_auto_result_set, :auto_result_after_ball, :after_wicket_auto_suspend, :after_wicket_not_created, :is_active, :market_template_id, :margin, :create_type, :market_type_category_id, :market_type_id, :rate_source, :predefined_value, :delay, :create, :create_ref_id, :open_ref_id, :action_type, :auto_result_type, :is_send_data, :is_bet_allowed, :line_type, :default_back_size, :default_lay_size, :default_is_send_data, :rate_diff) RETURNING "wrID"')
                            
                            if market["wrMarketTypeCategoryId"] in (WINNERTEAM, INNINGSSCORE):
                                if not market["wrIsPredefineMarket"] and not session_markets.empty:
    
                                    # #idx=session_markets["wrOver"].idxmax()
                                    # #last_row=session_markets.loc[idx]
                                    # max_overs=common.get_max_overs(commentary_id)
                                    # max_over_balls=common.overs_to_balls(max_overs,match_type_id)
                                    # market_balls=common.overs_to_balls(float(market["wrOver"]),match_type_id)
                                    # filtered_markets=session_markets[session_markets['wrOver'] == max_overs]
                                    # filtered_markets_row=filtered_markets.iloc[-1]
                                    
                                    # max_over_line = (current_score - iplData['Cumulative'][balls - 1] * (1 / filtered_markets_row["wrLineRatio"])) + filtered_markets_row["wrPredefinedValue"]
                                    # total_avg_runs=iplData["Cumulative"][max_over_balls-1]
                                    # percent_current = iplData["Cumulative"][balls-1] / total_avg_runs
                                    # percent_target = iplData["Cumulative"][market_balls-1] / total_avg_runs
                                 
                                    # runs_remaining = max_over_line - current_score
                                    # share_after_current = 1 - percent_current
                                    # share_between = percent_target - percent_current
                                    # expected_runs=0
                                    # if share_after_current == 0:
                                    #     expected_runs= max_over_line
                                    # else:
                                    #     expected_runs = (share_between / share_after_current) * runs_remaining
                                    # predicted_value= round(current_score + expected_runs, 2)
                                    # #predicted_value=(max_over_line*iplData['Cumulative'][market_balls - 1])/iplData['Cumulative'][max_over_balls-1]
                                    
                                    
                                    # market["wrPredefinedValue"] = predicted_value - (current_score - iplData['Cumulative'][balls - 1] )
                                    # #market["wrPredefinedValue"]=float(market["wrPredefinedValue"])*(maxover_line/float(iplData['Cumulative'].iloc[-1]))
                                                                    
                                    market["wrPredefinedValue"]=0
                                    
                            base_query= 'INSERT INTO "tblEventMarkets" ( "wrCommentaryId", "wrEventRefID", "wrTeamID", "wrInningsID", "wrMarketName", "wrStatus", "wrIsPredefineMarket", "wrTemplateType", "wrIsOver", "wrOver", "wrIsPlayer", "wrIsAutoCancel", "wrAutoOpenType", "wrAutoOpen", "wrAutoCloseType", "wrBeforeAutoClose", "wrAutoSuspendType", "wrBeforeAutoSuspend", "wrIsBallStart", "wrIsAutoResultSet", "wrAutoResultafterBall", "wrAfterWicketAutoSuspend", "wrAfterWicketNotCreated", "wrIsActive", "wrMarketTemplateId", "wrMargin", "wrCreateType", "wrMarketTypeCategoryId", "wrMarketTypeId", "wrRateSource", "wrPredefinedValue", "wrDelay", "wrCreate", "wrCreateRefId", "wrOpenRefId", "wrActionType", "wrAutoResultType", "wrIsSendData", "wrIsAllow", "wrLineType", "wrDefaultBackSize", "wrDefaultLaySize", "wrDefaultIsSendData", "wrRateDiff" '
                            params_query=') SELECT :commentary_id, :event_ref_id, :team_id, :innings_id, :market_name, :status, :is_predefine_market, :template_type, :is_over, :over, :is_player, :is_auto_cancel, :auto_open_type, :auto_open, :auto_close_type, :before_auto_close, :auto_suspend_type, :before_auto_suspend, :is_ball_start, :is_auto_result_set, :auto_result_after_ball, :after_wicket_auto_suspend, :after_wicket_not_created, :is_active, :market_template_id, :margin, :create_type, :market_type_category_id, :market_type_id, :rate_source, :predefined_value, :delay, :create, :create_ref_id, :open_ref_id, :action_type, :auto_result_type, :is_send_data, :is_bet_allowed, :line_type, :default_back_size, :default_lay_size, :default_is_send_data, :rate_diff '
                            conditions_query='WHERE NOT EXISTS ( SELECT 1 FROM "tblEventMarkets" WHERE "wrCommentaryId" = :commentary_id AND "wrMarketTypeCategoryId" = :market_type_category_id AND "wrTeamID" = :team_id AND "wrOver" = :over ) RETURNING "wrID"'
                            
                            query2 = text('INSERT INTO "tblMarketRunners" ("wrEventMarketId", "wrRunner", "wrLine", "wrOverRate", "wrUnderRate", "wrBackPrice", "wrBackSize", "wrLayPrice", "wrLaySize", "wrLastUpdate", "wrSelectionId", "wrSelectionStatus") VALUES (:market_id, :runner, :line, :over_rate, :under_rate, :back_price, :back_size, :lay_price, :lay_size, :last_update, :selection_id, :selection_status) RETURNING "wrRunnerId"')
    
                            if not is_only:
                                if balls >= market["autoOpenBalls"]:
                                    market["wrStatus"] = OPEN
                                else:
                                    market["wrStatus"] = INACTIVE
    
                            
                            max_overs = common.get_max_overs(commentary_id)
    
                            if market["wrMarketTypeCategoryId"] == CARDDELIVERY:
                                params={
                                    'commentary_id': int(market["wrCommentaryId"]),
                                    'event_ref_id': str(market["wrEventRefID"]),
                                    'team_id': int(market["wrTeamID"]),
                                    'innings_id': int(market["wrInningsID"]),
                                    'market_name': str(market['wrMarketName']),
                                    'status': int(market["wrStatus"]),
                                    'is_predefine_market': bool(market['wrIsPredefineMarket']),
                                    'template_type': int(market['wrTemplateType']),
                                    'is_over': bool(market['wrIsOver']),
                                    'over': float(market['wrOver']),
                                    'is_player': bool(market['wrIsPlayer']),
                                    'is_auto_cancel': bool(market['wrIsAutoCancel']),
                                    'auto_open_type': int(market['wrAutoOpenType']),
                                    'auto_open': float(market['wrAutoOpen']),
                                    'auto_close_type': int(market['wrAutoCloseType']),
                                    'before_auto_close': float(market['wrBeforeAutoClose']),
                                    'auto_suspend_type': int(market['wrAutoSuspendType']),
                                    'before_auto_suspend': float(market['wrBeforeAutoSuspend']),
                                    'is_ball_start': bool(market['wrIsBallStart']),
                                    'is_auto_result_set': bool(market['wrIsAutoResultSet']),
                                    'auto_result_after_ball': int(market['wrAutoResultafterBall']),
                                    'after_wicket_auto_suspend': int(market['wrAfterWicketAutoSuspend']),
                                    'after_wicket_not_created': int(market['wrAfterWicketNotCreated']),
                                    'is_active': bool(market['wrIsActive']),
                                    'market_template_id': int(market['wrMarketTemplateId']),
                                    'margin': float(market['wrMargin']),
                                    'create_type': int(market["wrCreateType"]),
                                    'market_type_category_id': int(market["wrMarketTypeCategoryId"]),
                                    'market_type_id': int(market["wrMarketTypeId"]),
                                    'rate_source': int(market["wrRateSource"]),
                                    'predefined_value': float(market["wrPredefinedValue"]),
                                    'delay': int(market["wrDelay"]),
                                    'create': float(market["wrCreate"]),
                                    'create_ref_id': int(market["wrCreateRefId"]),
                                    'open_ref_id': int(market["wrOpenRefId"]),
                                    'action_type': int(market["wrActionType"]),
                                    'auto_result_type': int(market["wrAutoResultType"]),
                                    'is_send_data': bool(market['wrIsSendData']),
                                    'is_bet_allowed': bool(market['wrIsAllow']),
                                    'line_type': int(market['wrLineType']),
                                    'default_back_size': int(market['wrDefaultBackSize']),
                                    'default_lay_size': int(market['wrDefaultLaySize']),
                                    'default_is_send_data': bool(market['wrDefaultIsSendData']),
                                    'rate_diff': int(market["wrRateDiff"]),
                                    'auto_suspend_after_chase': int(market["wrAutoSuspendAfterChase"]),
                                    'auto_not_create_after_chase': int(market["wrAutoNotCreateAfterChase"])
                                }
                                if balls==0:
                                    base_query+= ', "wrOpenTime" '
                                    params_query+=', :open_time '
                                    params["open_time"]=market["wrOpenTime"] 
                                
                                query1=text(base_query+params_query+conditions_query)
                                result = session.execute(query1, params)
                                
                                if result.rowcount > 0:
                                    market_id = result.fetchone()[0]
                                    market["wrID"] = market_id
        
                                    # Handle market runners
                                    deck=LD_DECK[key]
                                    card_counts = {card: deck.count(card) for card in LD_DISTINCT_CARDS}
                                    total_cards = len(deck)
                                    margin=1+float(market["wrMargin"])/100
                                    market_runner_data = []
                                    for card in LD_DISTINCT_CARDS:
                                        count = card_counts[card]
                                        display_card = CARD_DISPLAY_MAP.get(card, card)

                                        if count > 0:
                                            line = total_cards / (count * margin)
                                        else:
                                            line= 0
                                        
                                        
                                        selection_id=9 #default value
                                        if display_card == "Wicket":
                                            selection_id = 8
                                        elif display_card.isdigit():
                                            selection_id = int(display_card) + 1
                                        
                                        
                                        line=float(round(line,2))
                                        result = session.execute(query2, {
                                            'market_id': int(market_id),
                                            'runner': display_card,
                                            'line': line,
                                            'over_rate': line,
                                            'under_rate': 0,
                                            'back_price': line,
                                            'back_size': int(market["wrDefaultBackSize"]),
                                            'lay_price': 0,
                                            'lay_size': 0,
                                            'last_update': datetime.datetime.now(),
                                            'selection_id': int(selection_id),
                                            'selection_status': int(market["wrStatus"])
                                        })
                                        runner_id = result.fetchone()[0]
                                        
                                        
                                        row = {
                                           "wrRunnerId": runner_id,
                                           "wrSelectionStatus": int(market["wrStatus"]),
                                           "wrRunner": display_card,
                                           "wrLine": line,
                                           "wrOverRate": line,
                                           "wrUnderRate": 0,
                                           "wrBackPrice":line,
                                           "wrLayPrice": 0,
                                           "wrBackSize": int(market["wrDefaultBackSize"]),
                                           "wrLaySize": 0
                                       }
                                        
                                        
                                        market_runner_data.append(common.convert_runner_data(row))
                                    market_runner_data = [runner for sublist in market_runner_data for runner in sublist]
                                    wrdata = common.convert_event_market(market, market_runner_data)
                                    market['wrData'] = wrdata
        
                                    query3 = text('UPDATE "tblEventMarkets" SET "wrData"=:wr_data WHERE "wrID"=:market_id AND "wrCommentaryId"=:commentary_id')
                                    session.execute(query3, {'wr_data': wrdata, 'market_id': int(market["wrID"]), 'commentary_id': int(market["wrCommentaryId"])})
        
    
                                    transaction.commit()  # Commit the transaction
                                    return market_id
    
                            if market['wrOver'] <= max_overs and market["wrMarketTypeCategoryId"] != CARDDELIVERY:
                                query1=text(base_query+params_query+conditions_query)
                                result = session.execute(query1, {
                                    'commentary_id': int(market["wrCommentaryId"]),
                                    'event_ref_id': str(market["wrEventRefID"]),
                                    'team_id': int(market["wrTeamID"]),
                                    'innings_id': int(market["wrInningsID"]),
                                    'market_name': str(market['wrMarketName']),
                                    'status': int(market["wrStatus"]),
                                    'is_predefine_market': bool(market['wrIsPredefineMarket']),
                                    'template_type': int(market['wrTemplateType']),
                                    'is_over': bool(market['wrIsOver']),
                                    'over': float(market['wrOver']),
                                    'is_player': bool(market['wrIsPlayer']),
                                    'is_auto_cancel': bool(market['wrIsAutoCancel']),
                                    'auto_open_type': int(market['wrAutoOpenType']),
                                    'auto_open': float(market['wrAutoOpen']),
                                    'auto_close_type': int(market['wrAutoCloseType']),
                                    'before_auto_close': float(market['wrBeforeAutoClose']),
                                    'auto_suspend_type': int(market['wrAutoSuspendType']),
                                    'before_auto_suspend': float(market['wrBeforeAutoSuspend']),
                                    'is_ball_start': bool(market['wrIsBallStart']),
                                    'is_auto_result_set': bool(market['wrIsAutoResultSet']),
                                    'auto_result_after_ball': int(market['wrAutoResultafterBall']),
                                    'after_wicket_auto_suspend': int(market['wrAfterWicketAutoSuspend']),
                                    'after_wicket_not_created': int(market['wrAfterWicketNotCreated']),
                                    'is_active': bool(market['wrIsActive']),
                                    'market_template_id': int(market['wrMarketTemplateId']),
                                    'margin': float(market['wrMargin']),
                                    'create_type': int(market["wrCreateType"]),
                                    'market_type_category_id': int(market["wrMarketTypeCategoryId"]),
                                    'market_type_id': int(market["wrMarketTypeId"]),
                                    'rate_source': int(market["wrRateSource"]),
                                    'predefined_value': float(market["wrPredefinedValue"]),
                                    'delay': int(market["wrDelay"]),
                                    'create': float(market["wrCreate"]),
                                    'create_ref_id': int(market["wrCreateRefId"]),
                                    'open_ref_id': int(market["wrOpenRefId"]),
                                    'action_type': int(market["wrActionType"]),
                                    'auto_result_type': int(market["wrAutoResultType"]),
                                    'is_send_data': bool(market['wrIsSendData']),
                                    'is_bet_allowed': bool(market['wrIsAllow']),
                                    'line_type': int(market['wrLineType']),
                                    'default_back_size': int(market['wrDefaultBackSize']),
                                    'default_lay_size': int(market['wrDefaultLaySize']),
                                    'default_is_send_data': bool(market['wrDefaultIsSendData']),
                                    'rate_diff': int(market["wrRateDiff"])
                                })
                                if result.rowcount > 0:
                                    market_id = result.fetchone()[0]
                                    market["wrID"] = market_id
                                    
                                    if market["wrMarketTypeCategoryId"] ==WINNERTEAM:
                                        teams_data=common.get_both_teams(commentary_id)
                                        for i in range(len(teams_data)):
                                            session.execute(query2, {
                                                'market_id': market_id,
                                                'runner': teams_data[i],
                                                'line': 0,
                                                'over_rate': 0,
                                                'under_rate': 0,
                                                'back_price': 0,
                                                'back_size': 100,
                                                'lay_price': 0,
                                                'lay_size': 100,
                                                'last_update': datetime.datetime.now(),
                                                'selection_id': f"{market_id}01",
                                                'selection_status': INACTIVE
                                            })
                                        transaction.commit()  # Commit the transaction
                                        print("matchwinenr created")
                                        print("insertion match winner result is ", market["wrIsResult"])
                                        return market_id
                                    else:
                                        

                                        
                                        predicted_value=math.ceil(13.7)

                                            
                                        margin = 1 + (float(market["wrMargin"]) / 100)
                                        new_predicted_value = int(predicted_value) + 0.5
                                        over_value = 1 / (margin / (1 + math.exp(-(predicted_value - new_predicted_value))))
                                        under_value = 1 / (margin / (1 + math.exp(predicted_value - new_predicted_value)))
                                        over_value, under_value = round(over_value, 2), round(under_value, 2)
                                        lay_price=math.ceil(predicted_value)
                                        
                                        if (market["wrLineType"]==LAYLINE):
                                            back_price=lay_price
                                        else:
                                            back_price = lay_price + market["wrRateDiff"]
                                        
                                        session.execute(query2, {
                                            'market_id': market_id,
                                            'runner': market["wrMarketName"],
                                            'line': predicted_value,
                                            'over_rate': over_value,
                                            'under_rate': under_value,
                                            'back_price': back_price,
                                            'back_size': 100,
                                            'lay_price': lay_price,
                                            'lay_size': 100,
                                            'last_update': datetime.datetime.now(),
                                            'selection_id': f"{market_id}01",
                                            'selection_status': INACTIVE
                                        })
                                    transaction.commit()  # Commit the transaction
                                    return market_id
                              
                        else:
                            return if_record_exist[0][0]
            except Exception as e:
                print("An error occurred:", e)
                transaction.rollback()  
                # Rollback the transaction in case of error
                raise  # Re-raise the exception for further handling
        return market["wrID"]







def process_innings_score_markets(current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls,remaining_wickets,card, target,current_innings, remainings_balls, total_overs):
    print("starting time of innings score is ",time.time())

    stime = time.time()
    global LD_INNINGSSCORE_MARKETS, LD_DECK, WICKETDEDUCTIONS
    wicket_deduction = 1
    key = f"{commentary_id}_{commentary_team}"

    if key in LD_INNINGSSCORE_MARKETS:
        event_markets = LD_INNINGSSCORE_MARKETS[key]
        print("innings markets are ", event_markets)
        deck=LD_DECK[key]
        runner_data = []
        event_data = []
        market_datalog = []
        socket_data = []
        total_overs=common.get_max_overs(commentary_id)
        innings_balls=common.overs_to_balls(total_overs,match_type_id)
        remainings_balls=innings_balls-total_balls
        for index, row in event_markets.iterrows():
            if row["wrStatus"] != SETTLED and  total_balls >= row["createBalls"]:

                selection_status = NOTCREATED
                fixed_line_value=over_value=under_value=back_price=lay_price = 0
                lay_size=back_size = 100
                market_runner = []
                is_update = False
                is_SendData = True
                predicted_value = 0
                marketname=""
                before_auto_close=0
                innings_score_frequencies = defaultdict(int)
                
                if row["wrStatus"] == SUSPEND:
                    row["wrStatus"] = OPEN

                
                if total_balls >= int(row["createBalls"]) and total_balls < int(row["beforeAutoCloseBalls"]) - 1 and row["wrStatus"] not in (OPEN, SUSPEND, CLOSE):
                    market_id = insert_markets_to_db(row, total_balls, total_wicket, False, commentary_id, match_type_id, commentary_team,current_score)
                    row["wrID"] = market_id
                    event_markets.loc[index] = row

                updated_market, is_update = open_close_market(row, total_balls, total_wicket)
                if is_wicket == 1:
                    updated_market["wrPredefinedValue"] -= wicket_deduction
                event_markets.loc[index] = updated_market
                if (row["wrStatus"] in (OPEN, INACTIVE, SUSPEND) or
                    (row["wrStatus"] == CLOSE and total_balls >= row["beforeAutoCloseBalls"] and total_balls <= row["overBalls"]) or
                    (row["wrStatus"] == CLOSE and total_balls == row["overBalls"] + row["wrAutoResultafterBall"])):
                    if total_balls == 0:
                        predicted_value = row["wrPredefinedValue"] + current_score
                        
                    else:
                        
                        # pred_over_sess_1, pred_over_sess_2, innings_run, fow, win_prob, lose_prob = prediction.cached_predictions(
                        # commentary_id, commentary_team, match_type_id, current_ball, current_score,
                        # remaining_wickets, card, current_innings, target, 0,0, remainings_balls, total_overs
                        # )
                        print("starting innings score prediction")
                        
                        
                        
                        # win_prob,lose_prob,innings_runs= prediction.cached_bookmaker(
                        #       commentary_id, commentary_team, match_type_id, current_ball, current_score,
                        #       remaining_wickets, card, current_innings, target, 0,0, remainings_balls, total_overs
                        #       )
                        
                        if total_wicket==0:
                            predicted_value =  current_score + (6 - (current_ball*10)) * (80 - current_score) / (35 - (current_ball*10))
                        
                        if total_wicket==1 and current_ball*10 < 6:
                            predicted_value=predicted_value-WICKETDEDUCTIONS.get(current_ball*10)
                        
                        
                        
                        print("innings run prediction done")
#                        predicted_value = innings_runs
                        #predicted_value = int(round(innings_runs + random.gauss(1.5, 0.8)))
                        #print("after gauss adjustment", predicted_value)
                    
                    if predicted_value > 0:
                        predicted_value=round(predicted_value,1)
                        #predicted_value=common.round_down(predicted_value)
                        predicted_value=math.ceil(predicted_value)

                            
                        margin = 1 + (float(row["wrMargin"]) / 100)
                        new_predicted_value = int(predicted_value) + 0.5
                        over_value = 1 / (margin / (1 + math.exp(-(predicted_value - new_predicted_value))))
                        under_value = 1 / (margin / (1 + math.exp(predicted_value - new_predicted_value)))
                        over_value, under_value = round(over_value, 2), round(under_value, 2)
                        #lay_price = common.custom_round(predicted_value)
                        lay_price=math.ceil(predicted_value)

                        if (row["wrLineType"]==LAYLINE):
                            back_price=lay_price
                        else:
                            back_price = lay_price + row["wrRateDiff"]

                        lay_size, back_size = row["wrDefaultLaySize"], row["wrDefaultBackSize"]
                        fixed_line_value = round(predicted_value, 1)

                        row["minodds"] = min(row["minodds"] or back_price, back_price)
                        row["maxodds"] = max(row["maxodds"] or back_price, back_price)
                        row["openvalue"] = row["openvalue"] or back_price

                        event_markets.loc[index] = row
                        wicket_deduction += 2
                        
                        
                        if ( ((target is not None and target>1 ) and ( (fixed_line_value/(target-1)) >=0.91 )) or (target==1)):
                            row["wrStatus"]= SUSPEND
                            selection_status=SUSPEND
                            
                        selection_status = CLOSE if row["wrStatus"] == CLOSE else OPEN
                        is_SendData = row["wrDefaultIsSendData"] if selection_status == OPEN else is_SendData

                else:
                    if row["wrStatus"] == CLOSE and float(current_ball) != float(row["wrOver"]) + (float(row["wrAutoResultafterBall"]) / 10):
                        selection_status = CLOSE
                    elif row["wrStatus"] == SUSPEND:
                        selection_status = SUSPEND

                if (total_balls >= row["overBalls"] + row["wrAutoResultafterBall"] and row["wrIsAutoResultSet"] and row["wrStatus"] == CLOSE and row["wrStatus"] != SETTLED):
                    row["wrStatus"] = SETTLED
                    event_markets.loc[index] = row
                    selection_status = SETTLED
                    result = common.markets_result_settlement(row, commentary_id, commentary_team)
                    if result is None:
                        continue
                    row["wrResult"] = result
                    row["wrSettledTime"] = datetime.datetime.now().isoformat()


                market_runner_row = common.fetch_runner_data(selection_status, row)
                if len(market_runner_row) > 0:
                    runner_data_dict = {
                        "wrRunner": market_runner_row["wrRunner"].iloc[0],
                        "wrLine": fixed_line_value,
                        "wrOverRate": over_value,
                        "wrUnderRate": under_value,
                        "wrBackPrice": back_price,
                        "wrLayPrice": lay_price,
                        "wrBackSize": back_size,
                        "wrLaySize": lay_size,
                        "wrSelectionStatus": int(row["wrStatus"]),
                        "wrEventMarketId": int(row["wrID"]),
                        "wrRunnerId": int(market_runner_row["wrRunnerId"].iloc[0])
                    }
                    row["wrIsSendData"] = is_SendData
                    runner_data.append(runner_data_dict)
                    market_runner_row = pd.DataFrame([runner_data_dict])
                    market_runner = common.convert_runner_data(market_runner_row)
                    json_event_market = common.convert_event_market(row, market_runner)
                    json_socket_data = common.convert_socket_data(row, market_runner, ball_by_ball_id)

                    event_data.append(common.parse_event_data(row, json_event_market, is_SendData))

                    market_datalog.append({
                        "wrCommentaryId": commentary_id,
                        "wrEventMarketId": row["wrID"],
                        "wrData": json_event_market,
                        "wrUpdateType": 1,
                        "wrIsSendData": is_SendData
                    })

                    row["wrData"] = json_event_market
                    socket_data.append(json_socket_data)

                event_markets.loc[index] = row
                LD_INNINGSSCORE_MARKETS[key] = event_markets
        print("Execution time for innings score without db is", time.time() - stime)

        if runner_data and market_datalog and event_data:
            runner_json = json.dumps(runner_data)
            market_datalog_json = json.dumps(market_datalog)
            eventmarket_json = json.dumps(event_data)
            common.send_data_to_socket_async(commentary_id, socket_data)
            common.update_database_async(runner_json, market_datalog_json, eventmarket_json)

    print("Execution time for innings score is", time.time() - stime)
    print("closing time for innings score is", time.time())


def process_match_winner_markets(current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls,remaining_wickets,card, target_score, current_innings, remainings_balls, total_overs):

    stime=time.time()
    global LD_WINNER_MARKETS, LD_DECK
    print("starting time of match winner is ",time.time())

    wicket_deduction = 1
    key = f"{commentary_id}"
    key2=f"{commentary_id}_{commentary_team}"

    if key in LD_WINNER_MARKETS:
        event_markets = LD_WINNER_MARKETS[key]
        deck=LD_DECK[key2]
        if not event_markets.empty:
            teams_data=common.get_commentary_teams(commentary_id,1)
            score_frequencies = defaultdict(int)

            runner_data = []
            event_data = []
            market_datalog = []
            socket_data = []
            total_overs=common.get_max_overs(commentary_id)
            innings_balls=common.overs_to_balls(total_overs,match_type_id)
            remainings_balls=innings_balls-total_balls

            wght_win_prob = []
            wght_lose_prob = []
            win_prob=0
            lose_prob=0
            for index, row in event_markets.iterrows():
                if row["wrStatus"] != SETTLED and total_balls >= row["createBalls"]:
                    selection_status = NOTCREATED
                    market_runner = []
                    is_SendData = True
                    fixed_line_value=over_value=under_value=back_price=lay_price = 0
                    lay_size=back_size = 100
                    market_runner_row = pd.DataFrame()

                    if row["wrStatus"] == SUSPEND:
                        row["wrStatus"] = OPEN
                    
                    
                    updated_market, is_update = open_close_market(row, total_balls, total_wicket)
                    if is_wicket == 1:
                        updated_market["wrPredefinedValue"] -= wicket_deduction
                    event_markets.loc[index] = updated_market
                    
                    if total_balls >= int(row["createBalls"]) and total_balls < int(row["beforeAutoCloseBalls"]) - 1 and row["wrStatus"] not in (SUSPEND, CLOSE):
                        market_id = insert_markets_to_db(row, total_balls, total_wicket, False, commentary_id, match_type_id, commentary_team,current_score)
                        row["wrID"] = market_id
                        
                    

                    if (
                        (row["wrStatus"] in (OPEN, INACTIVE, SUSPEND) or
                         (row["wrStatus"] == CLOSE and total_balls >= row["beforeAutoCloseBalls"] and total_balls <= row["overBalls"]) or
                         (row["wrStatus"] == CLOSE and total_balls == row["overBalls"] + row["wrAutoResultafterBall"]))):

                        if row["wrStatus"] == CLOSE:
                            selection_status = CLOSE
                        elif row["wrStatus"] == OPEN:
                            selection_status = OPEN
                            is_SendData = row["wrDefaultIsSendData"]

                        if total_balls >= row["overBalls"] + row["wrAutoResultafterBall"] and row["wrIsAutoResultSet"] and row["wrStatus"] == CLOSE and row["wrStatus"] != SETTLED:
                            market_runner_row = common.fetch_runner_data(SETTLED, row)
                        else:
                            market_runner_row = common.fetch_runner_data(selection_status, row)
                            
                        print("the market winenr runner rows are ", market_runner_row)
                        if len(market_runner_row) > 0:
                            print("going for simulations")
                            # if total_balls >= row["overBalls"] + row["wrAutoResultafterBall"] and row["wrIsAutoResultSet"]:
                            #     runs = common.get_market_score(commentary_id, commentary_team, int(row["wrOver"]), True)
                            #     if runs is None:
                            #         continue
                            #     #market_runner_row["wrSelectionStatus"] = market_runner_row["wrRunner"].apply(lambda x: WIN if runs % 2==0 else LOSE)
                            #     market_runner_row["wrSelectionStatus"] = market_runner_row["wrRunner"].apply( lambda x: WIN if ((runs % 2 == 0 and "even" in str(x.lower())) or (runs % 2 != 0 and "odd" in str(x.lower()))) else LOSE )
                            #     id_of_winner = market_runner_row.loc[market_runner_row["wrSelectionStatus"] == WIN, "wrRunnerId"].tolist()
                            #     row["wrResult"] = id_of_winner[0]
                            #     selection_status = SETTLED
                            #     row["wrStatus"] = SETTLED
                            #     row["wrSettledTime"] = datetime.datetime.now().isoformat()
                            
                            
                      #      pred_over_sess_1, pred_over_sess_2, innings_run, fow, win_prob, lose_prob = prediction.cached_predictions(
                      #      commentary_id, commentary_team, match_type_id, current_ball, current_score,
                      #      remaining_wickets, card, current_innings, target_score, 0,0, remainings_balls, total_overs
                      #      )
                            print("startign match winner prediction")
                            win_prob,lose_prob,innings_runs= prediction.cached_bookmaker(
                                  commentary_id, commentary_team, match_type_id, current_ball, current_score,
                                  remaining_wickets, card, current_innings, target_score, 0,0, remainings_balls, total_overs
                                  )
                            print("win prob is ", win_prob)
                            
                            __,team_shortname=teams_data[0],teams_data[1]
                            n1=0
                            n2=0
#                            lose_prob=1-win_prob
                            if(win_prob>0 and lose_prob >0):
                                n1=win_prob/(win_prob+lose_prob)
                                n2=lose_prob/(win_prob+lose_prob)
                            predicted_value_1=0
                            runner_status = int(row["wrStatus"]) 
                            
                            margin = 1 + (float(row["wrMargin"]) / 100)

                            if ( (n1>0 and 1/(n1*margin)<1.01)   or (n2>0 and 1/(n2*margin)<1.01) ):
                                row["wrStatus"]= SUSPEND
                                selection_status=SUSPEND
                                runner_status=SUSPEND
                            
                            for i in range(len(market_runner_row)):
                                # if current_innings==1:
                                #     if team_shortname==market_runner_row.loc[i, 'wrRunner']:
                                #         predicted_value_1=n2
                                #     else:
                                #         predicted_value_1=n1
                                    
                                # elif current_innings==2:
                                #     if team_shortname==market_runner_row.loc[i, 'wrRunner']:
                                #         predicted_value_1=n1
                                #     else:
                                #         predicted_value_1=n2
                                if team_shortname==market_runner_row.loc[i, 'wrRunner']:
                                    predicted_value_1=n1
                                else:
                                    predicted_value_1=n2

                                print("original predicted value is ", predicted_value_1)
                                
                                
                                if n1>0 and n2>0:
                                
                                
                                    predicted_value=1/(predicted_value_1*margin)
    
                                    
                                    
                   
                                    new_predicted_value = int(predicted_value) + 0.5    #optional
                                    over_value = 1 / (margin / (1 + math.exp(-(predicted_value - new_predicted_value))))    #optional
                                    under_value = 1 / (margin / (1 + math.exp(predicted_value - new_predicted_value)))     #optional
                                    
                                    over_value, under_value = round(over_value, 2), round(under_value, 2)     #optional
                                    
                                    #lay_price = common.custom_round(predicted_value)
                                    #back_price = lay_price + row["wrRateDiff"]
                                    
                                    back_price=predicted_value
                                    
                                    initial_lay_price=predicted_value_1/margin
                                    lay_price=1/initial_lay_price
                                    
                                    lay_size=row["wrDefaultLaySize"]
                                    back_size =  row["wrDefaultBackSize"]
                                    fixed_line_value = round(predicted_value, 1)
    
                                    row["minodds"] = min(row["minodds"] or back_price, back_price)
                                    row["maxodds"] = max(row["maxodds"] or back_price, back_price)
                                    row["openvalue"] = row["openvalue"] or back_price
    
                                    event_markets.loc[index] = row
                                    wicket_deduction += 2
    
                                    selection_status = CLOSE if row["wrStatus"] == CLOSE else OPEN
                                    
                                    
                                else:
                                    fixed_line_value=0
                                    row["wrStatus"]= SUSPEND
                                    selection_status=SUSPEND
                                    runner_status=SUSPEND
                                    if predicted_value_1==0:
                                        back_price=100
                                        lay_price=0
                                        
                                    else:
                                        back_price=0
                                        lay_price=1.01
                                is_SendData = row["wrDefaultIsSendData"] if selection_status == OPEN else is_SendData
                                runner_data_dict = {
                                    "wrRunner": market_runner_row.loc[i, 'wrRunner'],
                                    "wrLine": round(fixed_line_value, 1),
                                    "wrOverRate": float(over_value),
                                    "wrUnderRate": float(under_value),
                                    "wrBackPrice": float(round(back_price, 2)),
                                    "wrLayPrice": float(round(lay_price, 2)),
                                    "wrBackSize": float(back_size),
                                    "wrLaySize": float(lay_size),
                                    "wrSelectionStatus": runner_status,
                                    "wrEventMarketId": int(row["wrID"]),
                                    "wrRunnerId": int(market_runner_row.loc[i, 'wrRunnerId'])
                                }
                                runner_data.append(runner_data_dict)
                                row["wrIsSendData"] = is_SendData
                                updated_runner_row = pd.DataFrame([runner_data_dict])
                                market_runner.append(common.convert_runner_data(updated_runner_row))

                            market_runner = [runner for sublist in market_runner for runner in sublist]

                    else:
                        if row["wrStatus"] == CLOSE and float(current_ball) != float(row["wrOver"]) + (float(row["wrAutoResultafterBall"]) / 10):
                            selection_status = CLOSE

                        if row["wrStatus"] == SUSPEND:
                            selection_status = SUSPEND

                    market_runner_row = common.fetch_runner_data(selection_status, row)

                    if len(market_runner_row) > 0:
                        print("insde runner")
                        row["wrIsSendData"] = is_SendData
                        json_event_market = common.convert_event_market(row, market_runner)
                        json_socket_data = common.convert_socket_data(row, market_runner, ball_by_ball_id)

                        event_data.append(common.parse_event_data(row, json_event_market, is_SendData))

                        market_datalog.append({
                            "wrCommentaryId": commentary_id,
                            "wrEventMarketId": row["wrID"],
                            "wrData": json_event_market,
                            "wrUpdateType": 1,
                            "wrIsSendData": is_SendData,
                            "wrPredefinedValue": 0 if row["wrPredefinedValue"] is None or row["wrPredefinedValue"]<0 else row["wrPredefinedValue"]
                        })

                        row["wrData"] = json_event_market
                        socket_data.append(json_socket_data)

                    event_markets.loc[index] = row
                    LD_WINNER_MARKETS[key] = event_markets

            if runner_data and market_datalog and event_data:
                runner_json = json.dumps(runner_data)
                market_datalog_json = json.dumps(market_datalog)
                eventmarket_json = json.dumps(event_data)
                common.send_data_to_socket_async(commentary_id, socket_data)
                common.update_database_async(runner_json, market_datalog_json, eventmarket_json)

    print("Execution time for match winner is", time.time() - stime)
    print("closing time for match winner is", time.time())


def process_card_delivery_markets(current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls,remaining_wickets,card, target_score, current_innings, remainings_balls, total_overs):
    print("starting time for last digit is ",time.time())

    global LD_CARDDELIVERY_MARKETS, LD_DECK, LD_DISTINCT_CARDS, LD_CARDS_RECEIVED, CARD_DISPLAY_MAP
    stime=time.time()
    key = f"{commentary_id}_{commentary_team}"

    if key in LD_CARDDELIVERY_MARKETS:
        event_markets = LD_CARDDELIVERY_MARKETS[key]
        if not event_markets.empty:

            runner_data = []
            event_data = []
            market_datalog = []
            socket_data = []

            for index, row in event_markets.iterrows():
                if row["wrStatus"] != SETTLED and total_balls >= row["createBalls"]:
                    selection_status = NOTCREATED
                    market_runner = []
                    is_update = False
                    is_SendData = True
                    market_runner_row = pd.DataFrame()

                    if row["wrStatus"] == SUSPEND:
                        row["wrStatus"] = OPEN
                    
                    
                    updated_market, is_update = open_close_market(row, total_balls, total_wicket)
                    # if is_wicket == 1:
                    #     updated_market["wrPredefinedValue"] -= wicket_deduction
                    event_markets.loc[index] = updated_market
                    
                    if total_balls >= int(row["createBalls"]) and total_balls < int(row["beforeAutoCloseBalls"]) and row["wrStatus"] not in (SUSPEND, CLOSE):

                        market_id = insert_markets_to_db(row, total_balls, total_wicket, False, commentary_id, match_type_id, commentary_team,current_score, target_score)
                        if row["wrID"] != market_id:
                            row["wrID"] = market_id
                        
                    

                    if (
                        (row["wrStatus"] in (OPEN, INACTIVE, SUSPEND) or
                         (row["wrStatus"] == CLOSE and total_balls >= row["beforeAutoCloseBalls"] and total_balls <= row["overBalls"]) or
                         (row["wrStatus"] == CLOSE and total_balls == row["overBalls"] + row["wrAutoResultafterBall"]))):

                        if row["wrStatus"] == CLOSE:
                            selection_status = CLOSE
                        elif row["wrStatus"] == OPEN:
                            selection_status = OPEN
                            is_SendData = row["wrDefaultIsSendData"]
                        print("overballs are ",row["overBalls"])
                        print("autoresult after balls are ",row["wrAutoResultafterBall"])
                        print("is update is ", is_update)
                        if total_balls >= row["overBalls"] + row["wrAutoResultafterBall"] and row["wrIsAutoResultSet"] and row["wrStatus"] == CLOSE and row["wrStatus"] != SETTLED:
                            market_runner_row = common.fetch_runner_data(SETTLED, row)
                            print("for settle runner is ", market_runner_row)
                        else:
                            market_runner_row = common.fetch_runner_data(selection_status, row)

                        if len(market_runner_row) > 0:

                            if total_balls >= row["overBalls"] + row["wrAutoResultafterBall"] and row["wrIsAutoResultSet"]:
                                print("going to settle market ", row["wrMarketName"])
                                card_for_ball = next(
                                    (x["card"] for x in LD_CARDS_RECEIVED[f"{commentary_id}_{commentary_team}"] if x["ball"] == current_ball),
                                    None
                                )
                                
                                
                                display_card = CARD_DISPLAY_MAP.get(card_for_ball, card_for_ball)
                                print("display card is ",display_card)
                                if card_for_ball is None:
                                    continue
                                market_runner_row["wrSelectionStatus"] = market_runner_row["wrRunner"].apply(lambda x: WIN if x == str(display_card) else LOSE)
                                id_of_winner = market_runner_row.loc[market_runner_row["wrSelectionStatus"] == WIN, "wrRunnerId"].tolist()
                                row["wrResult"] = id_of_winner[0]
                                selection_status = SETTLED
                                row["wrStatus"] = SETTLED
                                row["wrSettledTime"] = datetime.datetime.now().isoformat()
                                event_markets.loc[index] = row
                                print("settled market")



                            deck=LD_DECK[key]
                            card_counts = {card: deck.count(card) for card in LD_DISTINCT_CARDS}
                            total_cards = len(deck)
                            margin=1+float(row["wrMargin"])/100
                            
                            for card in LD_DISTINCT_CARDS:
                                count = card_counts[card]
                                display_card = CARD_DISPLAY_MAP.get(card, card)

                                if count > 0:
                                    line = total_cards / (count * margin)
                                else:
                                    line= 0
                                
                                filtered_df = market_runner_row[market_runner_row['wrRunner'] == display_card]

                                runner_status = int(row["wrStatus"]) if row["wrStatus"] != SETTLED else int(filtered_df["wrSelectionStatus"].iloc[0])

                                
                                line=float(round(line,2))
                                runner_data_dict = {
                                   "wrRunnerId": int(filtered_df["wrRunnerId"].iloc[0]),
                                   "wrSelectionStatus": runner_status,
                                   "wrRunner": display_card,
                                   "wrLine": line,
                                   "wrOverRate": line,
                                   "wrUnderRate": 0,
                                   "wrBackPrice":line,
                                   "wrLayPrice": 0,
                                   "wrBackSize": row["wrDefaultBackSize"],
                                    "wrEventMarketId": int(row["wrID"]),
                                   "wrLaySize": 0
                               }
                                runner_data.append(runner_data_dict)
                                row["wrIsSendData"] = is_SendData
                                updated_runner_row = pd.DataFrame([runner_data_dict])
                                market_runner.append(common.convert_runner_data(updated_runner_row))

                            market_runner = [runner for sublist in market_runner for runner in sublist]

                    else:
                        if row["wrStatus"] == CLOSE and float(current_ball) != float(row["wrOver"]) + (float(row["wrAutoResultafterBall"]) / 10):
                            selection_status = CLOSE

                        if row["wrStatus"] == SUSPEND:
                            selection_status = SUSPEND

                    market_runner_row = common.fetch_runner_data(selection_status, row)

                    if len(market_runner_row) > 0:
                        row["wrIsSendData"] = is_SendData
                        json_event_market = common.convert_event_market(row, market_runner)
                        json_socket_data = common.convert_socket_data(row, market_runner, ball_by_ball_id)

                        event_data.append(common.parse_event_data(row, json_event_market, is_SendData))

                        market_datalog.append({
                            "wrCommentaryId": commentary_id,
                            "wrEventMarketId": row["wrID"],
                            "wrData": json_event_market,
                            "wrUpdateType": 1,
                            "wrIsSendData": is_SendData,
                            "wrPredefinedValue": 0 if row["wrPredefinedValue"] is None or row["wrPredefinedValue"]<0 else row["wrPredefinedValue"]
                        })

                        row["wrData"] = json_event_market
                        socket_data.append(json_socket_data)

                    event_markets.loc[index] = row
                    LD_CARDDELIVERY_MARKETS[key] = event_markets

            if runner_data and market_datalog and event_data:
                runner_json = json.dumps(runner_data)
                market_datalog_json = json.dumps(market_datalog)
                eventmarket_json = json.dumps(event_data)
                common.send_data_to_socket_async(commentary_id, socket_data)
                common.update_database_async(runner_json, market_datalog_json, eventmarket_json)

    print("Execution time for lastdigit is", time.time() - stime)
    print("closing time for lastdigit is", time.time())


def execute_function(func, args):
    return func(*args)



async def process_all_markets(current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id,remaining_wickets, card, target, current_innings):
    total_balls = common.overs_to_balls(float(current_ball), match_type_id)
    #executor = ProcessPoolExecutor()
    total_overs= await common.get_max_overs_async(commentary_id)
    innings_balls=common.overs_to_balls(total_overs,match_type_id)
    total_balls=common.overs_to_balls(current_ball,match_type_id)
    remainings_balls=innings_balls-total_balls
    
    loop = asyncio.get_event_loop()
    tasks = [
#        loop.run_in_executor(executor, process_over_session_markets, current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls,remaining_wickets, card,target, current_innings, remainings_balls, total_overs),
        loop.run_in_executor(executor, process_innings_score_markets, current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls,remaining_wickets, card,target, current_innings, remainings_balls, total_overs),

        loop.run_in_executor(executor, process_match_winner_markets, current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls,remaining_wickets, card, target, current_innings, remainings_balls, total_overs),
        loop.run_in_executor(executor, process_card_delivery_markets, current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls,remaining_wickets, card, target, current_innings, remainings_balls, total_overs),
        
#        loop.run_in_executor(executor, process_oddeven_markets, current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls, target ),
#        loop.run_in_executor(executor,process_lastdigit_markets,current_ball, run, commentary_id, current_score, commentary_team, match_type_id, is_wicket, total_wicket, ball_by_ball_id, total_balls, target )

    ]
    await asyncio.gather(*tasks)
    prediction.simulation_cache.clear_all_cache()

    
    
def suspend_remaining_markets(commentary_id,event_market):
    socket_data=[]  
    data=[]
    market_datalog=[]
    for index,row in event_market.iterrows():
        try:
            if row["wrStatus"] == OPEN:
                
        
                row["wrStatus"] = SUSPEND
                wrdata = json.loads(row["wrData"])
                wrdata["status"] = SUSPEND
                #wrdata["isSendData"]=True
                runner = wrdata["runner"][0]
                runner["status"] = SUSPEND
                wrdata["runner"][0] = runner
                row["wrData"] = json.dumps(wrdata)
                row['wrIsSendData']=True
                json_socket_data = common.convert_socket_data(row, wrdata["runner"])
                socket_data.append(json_socket_data)
                event_market.loc[index] = row
                data.append({
                    "eventid": row["wrID"],
                    "status": SUSPEND,
                    "data": row["wrData"],
                    "issenddata": True,
                    "lastupdate": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")
                })
                
                event_market_data=common.convert_event_market(row,wrdata["runner"])
                market_datalog.append({
                    "wrCommentaryId": commentary_id,
                    "wrEventMarketId": row["wrID"],
                    "wrData": event_market_data,
                    "wrUpdateType": 1,
                    "wrIsSendData": row['wrIsSendData']
                })
            
        except Exception as e:
            print(f"Error processing row {index}: {e}")
            continue
            
    if data:
        data_json = json.dumps(data)
        market_datalog_json=json.dumps(market_datalog)
        try:
            with get_db_session() as session:
                query_update_status = text('CALL update_market_status(:data_json)')
                session.execute(query_update_status, {"data_json": data_json})
                query_market_datalogs=text('CALL insert_market_datalogs(:market_datalog_json)')
                session.execute(query_market_datalogs, {"market_datalog_json": market_datalog_json})
                session.commit()
        except SQLAlchemyError as e:
            print(f"Database update failed: {e}")
            session.rollback()
            return

        try:
             common.send_data_to_socket_async(commentary_id,socket_data)
        except Exception as e:
          print(f"Error sending data to socket: {e}")
          

async def update_market_status(
    commentary_id,
    match_type_id,
    status,
    commentary_team,
    is_open_market,
    player_id
):
    loop = asyncio.get_running_loop()

    return await loop.run_in_executor(
        _market_status_executor,
        _update_market_status_sync,
        commentary_id,
        match_type_id,
        status,
        commentary_team,
        is_open_market,
        player_id
    )
def _update_market_status_sync(
    commentary_id,
    match_type_id,
    status,
    commentary_team,
    is_open_market,
    player_id
):
    with _market_status_lock:
        stime = time.time()
        print("starting time of update_market_status is", stime)

        global LD_STRIKE_TEAM
        global LD_INNINGSSCORE_MARKETS
        global LD_WINNER_MARKETS
        global LD_CARDDELIVERY_MARKETS

        commentary_team = None

        if commentary_id in LD_STRIKE_TEAM:
            commentary_team = LD_STRIKE_TEAM[f"{commentary_id}"]

        elif commentary_team is None or commentary_team == 0:
            try:
                with get_db_session() as session:
                    query = text("""
                        select "wrTeamId"
                        from "tblCommentaryTeams"
                        where "wrCommentaryId" = :commentary_id
                          and "wrTeamStatus" = 1
                        limit 1
                    """)

                    result = session.execute(
                        query,
                        {"commentary_id": commentary_id}
                    ).fetchone()

                    if result:
                        commentary_team = result[0]
                    else:
                        return

            except SQLAlchemyError as e:
                print(f"Database query failed: {e}")
                return

        if status not in {OPEN, SUSPEND}:
            return

        category_ids = {
            INNINGSSCORE: "LD_INNINGSSCORE_MARKETS",
            WINNERTEAM: "LD_WINNER_MARKETS",
            CARDDELIVERY: "LD_CARDDELIVERY_MARKETS",
        }

        socket_data = []
        data = []
        market_datalog = []

        now_str = datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")

        for category_id, global_var_name in category_ids.items():
            global_dict = globals()[global_var_name]

            if category_id == WINNERTEAM:
                key = f"{commentary_id}"
            else:
                key = f"{commentary_id}_{commentary_team}"

            event_market = global_dict.get(key)

            if event_market is None or event_market.empty:
                continue

            updated_indexes = []
            updated_wrdata = []
            updated_send_flags = []

            for row in event_market.itertuples():
                try:
                    index = row.Index

                    current_status = row.wrStatus
                    is_ball_start = bool(row.wrIsBallStart)

                    should_update = False
                    is_send_data = False

                    if (
                        current_status == OPEN
                        and status != OPEN
                        and (
                            (not is_open_market and is_ball_start is True)
                            or is_open_market is True
                        )
                    ):
                        should_update = True
                        is_send_data = True

                    elif (
                        current_status == SUSPEND
                        and status != SUSPEND
                        and is_ball_start is True
                    ):
                        should_update = True
                        is_send_data = False if status == OPEN else True

                    if not should_update:
                        continue

                    wrdata = json.loads(row.wrData)
                    wrdata["status"] = status

                    runners = wrdata.get("runner", [])

                    if category_id == CARDDELIVERY:
                        for item in runners:
                            item["status"] = status
                    else:
                        if runners:
                            runners[0]["status"] = status

                    wrdata_json = json.dumps(wrdata)

                    row_dict = row._asdict()
                    row_dict.pop("Index", None)

                    row_dict["wrStatus"] = status
                    row_dict["wrData"] = wrdata_json
                    row_dict["wrIsSendData"] = is_send_data

                    json_socket_data = common.convert_socket_data(
                        row_dict,
                        runners
                    )
                    socket_data.append(json_socket_data)

                    data.append({
                        "eventid": row.wrID,
                        "status": status,
                        "data": wrdata_json,
                        "issenddata": is_send_data,
                        "lastupdate": now_str,
                    })

                    event_market_data = common.convert_event_market(
                        row_dict,
                        runners
                    )

                    market_datalog.append({
                        "wrCommentaryId": commentary_id,
                        "wrEventMarketId": row.wrID,
                        "wrData": event_market_data,
                        "wrUpdateType": 1,
                        "wrIsSendData": is_send_data,
                    })

                    updated_indexes.append(index)
                    updated_wrdata.append(wrdata_json)
                    updated_send_flags.append(is_send_data)

                except Exception as e:
                    print(f"Error processing market row: {e}")
                    continue

            if updated_indexes:
                event_market.loc[updated_indexes, "wrStatus"] = status
                event_market.loc[updated_indexes, "wrData"] = updated_wrdata
                event_market.loc[updated_indexes, "wrIsSendData"] = updated_send_flags

                globals()[global_var_name][key] = event_market

        print("market dataframe processing time is", time.time() - stime)

        db_start = time.time()
        print("starting update_market_status database is", db_start)

        if data:
            data_json = json.dumps(data)
            market_datalog_json = json.dumps(market_datalog)

            try:
                with get_db_session() as session:
                    query_update_status = text(
                        "CALL update_market_status(:data_json)"
                    )
                    session.execute(
                        query_update_status,
                        {"data_json": data_json}
                    )

                    query_market_datalogs = text(
                        "CALL insert_market_datalogs(:market_datalog_json)"
                    )
                    session.execute(
                        query_market_datalogs,
                        {"market_datalog_json": market_datalog_json}
                    )

                    session.commit()

            except SQLAlchemyError as e:
                print(f"Database update failed: {e}")
                return

            try:
                common.send_data_to_socket_async(commentary_id, socket_data)
            except Exception as e:
                print(f"Error sending data to socket: {e}")

        print("ending update_market_status database is", time.time() - db_start)
        print("total update_market_status time is", time.time() - stime)
        
        
        
async def suspend_all_markets(data):
    for item in data:
        commentary_id = item["commentary_id"]
        match_type_id = item["match_type_id"]
        await update_market_status(commentary_id, match_type_id, SUSPEND,None, True)
    


async def end_current_innings(commentary_id, match_type_id, commentary_team):
    global LD_CARDS_RECEIVED, LD_DISPLAY_MAP
    category_ids = {

        INNINGSSCORE: 'LD_INNINGSSCORE_MARKETS',
        CARDDELIVERY:'LD_CARDDELIVERY_MARKETS'

    }
    
    
    socket_data = []
    data = []
    
    for status_increment in range(2):
        for category_id, global_var_name in category_ids.items():
            global_dict = globals()[global_var_name]
            key=f"{commentary_id}_{commentary_team}"
            if key in global_dict:
           
                event_market=globals()[global_var_name][f"{commentary_id}_{commentary_team}"] 
                for index, row in event_market.iterrows():
                    print("end innings market is ", row["wrMarketName"])
                    print("end innings the status is ", row["wrStatus"])
                    print("end innings the wrdata is ", row["wrData"])

                    status=CLOSE
                    result=None
                    if row["wrStatus"]!=SETTLED:
                        if row["wrStatus"]==CLOSE:
                            
                            if category_id ==CARDDELIVERY and row["wrMarketTypeCategoryId"] == CARDDELIVERY:
                                
                                
                                
                                last_card = max(
                                    LD_CARDS_RECEIVED[f"{commentary_id}_{commentary_team}"],
                                    key=lambda x: x["ball"]
                                )["card"]
                                
                                
                                display_card = CARD_DISPLAY_MAP.get(last_card, last_card)

                                if display_card is None:
                                    status=CANCEL
                                else: 
                                    status=SETTLED
                                    row["wrSettledTime"]=datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")

                                    market_runner_row=common.fetch_runner_data(SETTLED,row)

                                    market_runner_row["wrSelectionStatus"] = market_runner_row["wrRunner"].apply(lambda x: WIN if x == str(display_card) else LOSE)
                                    id_of_winner = market_runner_row.loc[market_runner_row["wrSelectionStatus"] == WIN, "wrRunnerId"].tolist()
                                    result=id_of_winner[0]
                                    row["wrResult"] = result
                                    selection_status = SETTLED
                                    row["wrStatus"] = SETTLED
                                    event_market.loc[index] = row


                                    
                                    

                            else:
                                result=common.markets_result_settlement(row,commentary_id,commentary_team, 0,True)
                                if result is None:
                                    continue
                                status=SETTLED
                                row["wrSettledTime"]=datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")

                            row["wrResult"]=result
    
                        row["wrStatus"] = status
                        if status==CLOSE:
                            row["wrCloseTime"] = datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")
                        if(row["wrData"] is not None and row["wrData"] not in  ("0",0)):                         
                            wrdata = json.loads(row["wrData"])
                            wrdata["status"] = status

                            if (category_id == CARDDELIVERY and status==SETTLED):
                                for item in wrdata["runner"]:
                                    if item["runnerId"]==row["wrResult"]:
                                        item["status"]=WIN
                                    else:
                                        item["status"]=LOSE
                            else:                        
                                for item in wrdata["runner"]:
                                    item["status"]=status

                            row["wrData"] = json.dumps(wrdata)
                            json_socket_data = common.convert_socket_data(row, wrdata["runner"])
                            socket_data.append(json_socket_data)
                            event_market.loc[index] = row
                            data.append({
                                "eventid": row["wrID"],
                                "status": status,
                                "data": row["wrData"],
                                "issenddata": True,
                                "lastupdate": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00"),
                                "result":int(result) if result is not None else result,
                                "settledtime": row["wrSettledTime"] if row["wrStatus"]==SETTLED else None,
                                "isresult": True if row["wrStatus"]==SETTLED else False,
                                "markettypecategoryid":row['wrMarketTypeCategoryId'],
                                "closetime":row["wrCloseTime"] if row["wrStatus"]==CLOSE else None
                            })
                            print("after adding market is ", row["wrMarketName"])
                            print("afetr adding market status is ", row["wrStatus"])
                    print("done")
                globals()[global_var_name][f"{commentary_id}_{commentary_team}"]=event_market
    
        
    
        if data:
            data_json = json.dumps(data)
            try:
                await common.execute_end_innings_status_async(data_json)
            except Exception as e:
                print(f"Database update failed: {e}")

    
    prediction.simulation_cache.clear_all_cache()

    common.send_data_to_socket_async(commentary_id,socket_data)


async def undo_score(current_ball,run,commentary_id,current_score,commentary_team,match_type_id,is_wicket,total_wicket,ball_by_ball_id):
    await update_player_market_status(commentary_id,commentary_team,SUSPEND)   
    await update_market_status(commentary_id, match_type_id, SUSPEND, commentary_team, False, None)


async def set_market_manual_close(commentary_id,match_type_id,commentary_team,status,event_market_id):
    category_ids = {

        INNINGSSCORE: 'LD_INNINGSSCORE_MARKETS',
        CARDDELIVERY: 'LD_CARDDELIVERY_MARKETS',

    }
    
    socket_data = []
    for category_id, global_var_name in category_ids.items():
        global_dict = globals()[global_var_name]
        key=f"{commentary_id}_{commentary_team}"
        key_total_event_run=f"{commentary_id}"
        event_market=pd.DataFrame()
        if key in global_dict:
            
            event_market=globals()[global_var_name][key] 
            if(status in (CLOSE,CANCEL)):
                for index,row in event_market.iterrows():
        
                    if(row["wrID"]==event_market_id):
                        row["wrStatus"]=status
                        wrdata=json.loads(row["wrData"])
                        wrdata["status"]=status
                        runner=wrdata["runner"][0]
                        runner["status"]=status
                        wrdata["runner"][0]=runner
                        row["wrData"]=json.dumps(wrdata)
                        json_socket_data = common.convert_socket_data(row, wrdata["runner"])
                        socket_data.append(json_socket_data)
                        event_market.loc[index] = row
                    
                    

            globals()[global_var_name][key] =event_market
    common.send_data_to_socket_async(commentary_id,socket_data)
    

async def set_market_manual_result(commentary_id,commentary_team,status,event_market_id, result):
    category_ids = {

        INNINGSSCORE: 'LD_INNINGSSCORE_MARKETS',

        CARDDELIVERY:'LD_CARDDELIVERY_MARKETS',

    }
    
    socket_data = []
    for category_id, global_var_name in category_ids.items():
        global_dict = globals()[global_var_name]
        key=f"{commentary_id}_{commentary_team}"
        key_total_event_run=f"{commentary_id}"
        event_market=pd.DataFrame()
        if  key in global_dict:
            event_market=globals()[global_var_name][key] 
                
            if(status in (CLOSE,CANCEL)):
                for index,row in event_market.iterrows():
        
                    if(row["wrID"]==event_market_id):
                        row["wrStatus"]=status
                        row["wrResult"]=result
                        wrdata=json.loads(row["wrData"])
                        wrdata["status"]=status
                        runner=wrdata["runner"][0]
                        runner["status"]=status
                        wrdata["runner"][0]=runner
                        row["wrData"]=json.dumps(wrdata)
                        json_socket_data = common.convert_socket_data(row, wrdata["runner"])
                        socket_data.append(json_socket_data)
                        event_market.loc[index] = row
                    
                    
            
            globals()[global_var_name][key] =event_market
    
async def end_current_commentary(commentary_id):
   
    global LD_INNINGSSCORE_MARKETS, LD_WINNER_MARKETS,CARDDELIVERY
    key=f"{commentary_id}"
    event_markets=pd.DataFrame()
    if key in LD_WINNER_MARKETS:
        event_markets=LD_WINNER_MARKETS[key]
    query=text('Select "wrShortName" from "tblCommentaryTeams" where "wrIsWin"= true and "wrCommentaryId"= :commentary_id')
    winner_team=""
    print("Market Runner DataFrame Info:")
    for col, dtype in zip(event_markets.columns, event_markets.dtypes):
        print(f"  {col:30} → {dtype}")
    with get_db_session() as session:
        try:
            df = pd.read_sql_query(query, session.bind, params={"commentary_id":commentary_id})
            if df.empty:
                winner_team=None
            if not df.empty and df['wrShortName'].iloc[0] is not None:
                winner_team = df['wrShortName'].iloc[0]
                
    
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
         
    current_status=CLOSE

    for i in range(2):
        runner_data = []
        event_data = []
        market_datalog = []
        market_runner_row=pd.DataFrame()
        
        for index,row in event_markets.iterrows():
            market_runner=[]
            
            if current_status==CLOSE:
                with get_db_session() as session:
                    query = text(
                         'SELECT * '
                         'FROM "tblMarketRunners" '
                         'WHERE "wrEventMarketId" = :wr_event_market_id '
                         'AND "wrSelectionStatus" Not IN :status_list'
                    )
                    params = {
                         "wr_event_market_id": row['wrID'],
                         "status_list": tuple([CLOSE, SETTLED])
                     }
                    market_runner_row = pd.read_sql(query, con=session.bind, params=params)
                #market_runner_row = common.fetch_runner_data(row["wrStatus"], row)
                print("market runner rows are ", market_runner_row)
                market_runner_row["wrSelectionStatus"] = CLOSE
                selection_status = CLOSE
                row["wrStatus"] = CLOSE
                row["wrCloseTime"] = datetime.datetime.now().isoformat()
                
            
            else:
                
                
                with get_db_session() as session:
                    query = text(
                         'SELECT * '
                         'FROM "tblMarketRunners" '
                         'WHERE "wrEventMarketId" = :wr_event_market_id '
                         'AND "wrSelectionStatus" = :status'
                    )
                    params = {
                         "wr_event_market_id": row['wrID'],
                         "status": CLOSE
                     }
                    market_runner_row = pd.read_sql(query, con=session.bind, params=params)
                #market_runner_row = common.fetch_runner_data(row["wrStatus"], row)
                print("market runner rows are ", market_runner_row)
                if winner_team is not None:
                    market_runner_row["wrSelectionStatus"] = market_runner_row["wrRunner"].apply(lambda x: WIN if x == winner_team else LOSE)        
                    id_of_winner = market_runner_row.loc[market_runner_row["wrSelectionStatus"] == WIN, "wrRunnerId"].tolist()
                    print("winner id is ", id_of_winner)
                    row["wrResult"] = id_of_winner[0]
                    selection_status = SETTLED
                    row["wrStatus"] = SETTLED
                    row["wrSettledTime"] = datetime.datetime.now().isoformat()
                elif winner_team is None:
                   
                    print("market runner rows are for cancel", market_runner_row)
                    market_runner_row["wrSelectionStatus"] = CANCEL
                    selection_status = CANCEL
                    row["wrStatus"] = CANCEL
                    
            
            market_runner_row["wrLastUpdate"] = market_runner_row["wrLastUpdate"].astype(str)
            event_markets.loc[index] = row
            market_runner_row=common.keep_runner_columns(market_runner_row)
            for _, row_runner in market_runner_row.iterrows():
    
                print("runner rows are ", row_runner)           
                row["wrIsSendData"] = True
                row_runner["wrLastUpdate"]=datetime.datetime.now().isoformat()
                updated_runner_row = pd.DataFrame([row_runner.to_dict()])
                market_runner.append(common.convert_runner_data(updated_runner_row))
                runner_data.append(row_runner.to_dict())
            print("going to append data")
            market_runner = [runner for sublist in market_runner for runner in sublist]
            
            json_event_market = common.convert_event_market(row, market_runner)
            
            row["wrData"] = json_event_market
            print("the wrISResult is ", row["wrIsResult"])
            print("the status is ", row["wrStatus"])
            event_data.append(common.parse_event_data(row, json_event_market, True))
            market_datalog.append({
                "wrCommentaryId": commentary_id,
                "wrEventMarketId": row["wrID"],
                "wrData": json_event_market,
                "wrUpdateType": 1,
                "wrIsSendData": True,
                "wrPredefinedValue": 0 if row["wrPredefinedValue"] is None or row["wrPredefinedValue"]<0 else row["wrPredefinedValue"]
            })
            print("appended all data")
        if runner_data and market_datalog and event_data:
            print("insertint end data to db")
            runner_json = json.dumps(runner_data)
            print("done runner json")
            market_datalog_json = json.dumps(market_datalog)
            print("done market data log json")
            eventmarket_json = json.dumps(event_data)
            print("doneeventmarket jsdon")
            common.update_database_async(runner_json, market_datalog_json, eventmarket_json)
            print("inserted end data to db")
            
            if current_status==CLOSE:
                current_status=SETTLED
                await asyncio.sleep(4)
    
    
    with get_db_session() as session:
        query = text(
             ' SELECT ct."wrTeamId", cm."wrMatchTypeId" from "tblCommentaryTeams" ct JOIN "tblCommentaries" cm ON ct."wrCommentaryId"=cm."wrCommentaryId" WHERE ct."wrCommentaryId"= :commentary_id AND ct."wrTeamStatus"=1  '
        )
        params = {
             "commentary_id": commentary_id
         }
        df = pd.read_sql(query, con=session.bind, params=params)
        values=df.iloc[0]
        print("he current team is ", values["wrTeamId"])
        await end_current_innings(commentary_id, int(values["wrMatchTypeId"]), int(values["wrTeamId"]))
    for global_dict in [
       
        LD_DEFAULT_VALUES,
        LD_CARDDELIVERY_MARKETS,
        LD_INNINGSSCORE_MARKETS,
        LD_CARDS_RECEIVED,
        LD_DECK
       
    ]:
        keys_to_delete = [key for key in global_dict.keys() if key.startswith(f"{commentary_id}")]
         
        # Remove the keys
        for key in keys_to_delete:
            del global_dict[key]
    prediction.simulation_cache.clear_all_cache()


def update_market_line(commentary_id, match_type_id, strike_team, data, current_score, ball):
    

    current_balls = 0
    socket_data = []
    balls_per_over = common.get_balls_per_over(match_type_id)
    if int(ball) == 0:
        current_balls = int(ball * 10)
    else:
        current_balls = int((round((ball - int(ball)), 1) * 10) + (int(ball) * balls_per_over))
    
    #query_tblrunner = text('UPDATE "tblMarketRunners" SET "wrLine"=:line, "wrLastUpdate"=:last_update WHERE "wrEventMarketId"=:event_market_id')
    #query_tbleventmarket = text('UPDATE "tblEventMarkets" SET "wrLastUpdate"=:last_update, "wrOpenOdds"=:open_odds, "wrMinOdds"=:min_odds, "wrMaxOdds"=:max_odds, "wrPredefinedValue"=:predefined_value WHERE "wrID"=:id')
    #query_market_datalog = text('INSERT INTO "tblMarketDataLogs" ("wrCommentaryId", "wrEventMarketId", "wrData", "wrUpdateType", "wrCreatedDate") VALUES (:commentary_id, :event_market_id, :data, :update_type, :created_date)')
    query_tbleventmarket = text('UPDATE "tblEventMarkets" SET "wrLastUpdate"=:last_update, "wrPredefinedValue"=:predefined_value WHERE "wrID"=:id')
    category_ids = {

        INNINGSSCORE: 'LD_INNINGSSCORE_MARKETS'

       
    }
    sorted_overs = sorted(data, key=lambda x: x['over'])
    print("the sorted overs are ",sorted_overs)
    for category_id, global_var_name in category_ids.items():
        for row in sorted_overs:

            global_dict = globals()[global_var_name]
            updated_team_id=row["team_id"]
            key=f"{commentary_id}_{strike_team}"
            key_total_event_run=f"{commentary_id}"
            event_market=pd.DataFrame()
            if  key in global_dict:
               
                event_market=globals()[global_var_name][key] 
                 
                if row["market_type_category_id"] == INNINGSSCORE:
                    for index, market_row in event_market.iterrows():
                        try:
                            
                            print("before update for market " + str(market_row["wrMarketName"]) + " is "+ str(market_row["wrPredefinedValue"]))

                            market_row["wrPredefinedValue"] = market_row["wrPredefinedValue"] + row["line_diff"]
                            print("the updated line for market " + str(market_row["wrMarketName"]) + " is "+ str(market_row["wrPredefinedValue"]))

                            if row["line_ratio"] != 0:
                                market_row["wrLineRatio"] = row["line_ratio"]
                            market_row["wrIsActive"] = row["is_active"]
                            market_row["wrIsSendData"] = row["is_senddata"]
                            market_row["wrIsAllow"] = row["is_allow"]
                            market_row["wrRateDiff"] = row["rate_diff"]
                            market_row["wrDefaultLaySize"] = row["lay_size"]
                            market_row["wrDefaultBackSize"] = row["back_size"]
                            market_row["wrData"] = row["data"]
                            
                            event_market.loc[index] = market_row
                            #print("the updated line for market " + str(market_row["wrMarketName"]) + " is "+ str(market_row["wrPredefinedValue"]))

                            #if current_balls > 0:
                            #    predicted_value = (current_score - iplData['Cumulative'][current_balls - 1] * (1 / market_row["wrLineRatio"])) + market_row["wrPredefinedValue"]
                            #elif current_balls==0:
                            predicted_value = market_row["wrPredefinedValue"] #+ row["value"]
                            market_row["wrPredefinedValue"] = predicted_value
    
                            if predicted_value > 0:
                                fancy_line_value = round(predicted_value)
                                fixed_line_value = round(predicted_value, 2)
                                
                                if market_row["wrMinOdds"] == 0 or market_row["wrMinOdds"] > (fancy_line_value + 1):
                                    market_row["wrMinOdds"] = fancy_line_value + 1
                                if market_row["wrMaxOdds"] == 0 or market_row["wrMaxOdds"] < (fancy_line_value + 1):
                                    market_row["wrMaxOdds"] = fancy_line_value + 1 
                                
                                
                    
                        except Exception as e:
                            print(f"Failed to update market row {market_row['wrID']}: {e}")
                            continue

            try:
                
                globals()[global_var_name][key] =event_market
            except Exception as e:
                print(f"Failed to save IPL data or market template: {e}")

def shuffle_cards(commentary_id, strike_team_id):
   global LD_DECK
   
   common.get_set_deck(commentary_id,strike_team_id)