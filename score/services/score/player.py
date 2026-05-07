# -*- coding: utf-8 -*-
"""
Created on Fri Nov 29 18:56:08 2024

@author: hurai
"""

from datetime import datetime
import os
import time
import json
import traceback
import logging
from typing import OrderedDict
import pandas as pd
import numpy as np
import math
import threading
from score.services.database.base import get_db_session 
from score.settings.base import DATA_TEMP_BASE_PATH
from score.services.score.config import LD_MARKET_TEMPLATE, LD_FOW_MARKETS, LD_DEFAULT_VALUES, LD_DECK

from score.services.score.config import CLOSE, OPEN, SUSPEND, NOTCREATED, SETTLED, BALL, OVER, INACTIVE, CANCEL,WICKET, DYNAMICLINE, STATICLINE, executor, OUTCOMESCORE, NUMSIMULATIONS1,NUMSIMULATIONS2
import warnings
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql import text
import csv
from score.services.score import common, prediction
import asyncio
from concurrent.futures import ThreadPoolExecutor,ProcessPoolExecutor
from multiprocessing import Pool
import random
from collections import defaultdict

warnings.filterwarnings('ignore')

LOG = logging.getLogger('app')



def check_existing_fow_partnership_market(commentary_id,commentary_team,fow_market_name, market_type_category_id):
    with get_db_session() as session:
        exiting_player_event_query = text('select * from "tblEventMarkets" where "wrCommentaryId"=:commentary_id and "wrTeamID"=:current_team_id  and "wrMarketTypeCategoryId"=:market_type_category_id and "wrMarketName"=:market_name and "wrStatus" not in (:CANCEL, :SETTLE)')
        players_event_details = pd.read_sql_query(exiting_player_event_query,session.bind,params={"commentary_id":commentary_id, "current_team_id":commentary_team,  "market_type_category_id":market_type_category_id,"market_name":fow_market_name,"CANCEL":CANCEL, "SETTLE":SETTLED})
    
    
    if len(players_event_details) > 0:
        return players_event_details
    else:
        return None
    
def get_wicket_player_details(commentary_id,current_team_id):
    player_runner_query = text('''
        SELECT w."wrBatterId" as wrBatterId, w."wrPlayerRun" as wrPlayerRun, w."wrTeamScore" as wrTeamScore,  
               w."wrWicketCount" as wrWicketCount, w."wrCommentaryBallByBallId" as wrCommentaryBallByBallId, 
               b."wrOverCount" as wrOverCount
        FROM "tblCommentaryWickets" w
        JOIN "tblCommentaryBallByBalls" b
        
        ON w."wrCommentaryBallByBallId" = b."wrCommentaryBallByBallId"
        
        WHERE w."wrCommentaryId" = :commentaryId and b."wrTeamId"=:teamId AND w."wrIsDeletedStatus"=False
        ORDER BY b."wrOverCount" ASC  
    ''')
    player_wicket_df = pd.DataFrame()
    try:
        with get_db_session() as session:
            result = session.execute(player_runner_query, {'commentaryId': commentary_id, 'teamId':current_team_id})
            player_wicket_df = pd.DataFrame(result.fetchall(), columns=result.keys())
            
        return player_wicket_df

    except Exception as err:
        LOG.error("Error fetching wicket player details: %s", str(err))
        return player_wicket_df

    return player_wicket_df

def create_fow_event_market(commentary_id,commentary_team,match_type_id, market_template_result, status, predefined,event_id,wicket_count,current_score): 
    markets_to_create=None
    global LD_FOW_MARKETS
    key = f"{commentary_id}_{commentary_team}"
    if key not in LD_FOW_MARKETS:
        column_names=common.get_column_names("tblEventMarkets")

        fow_markets=pd.DataFrame(columns=column_names)
    else:
        fow_markets=LD_FOW_MARKETS[f"{commentary_id}_{commentary_team}"]
        
    if wicket_count==0:
        markets_to_create=market_template_result["wrHowManyOpenMarkets"]
    else:
        markets_to_create=1
    market_name=market_template_result["wrTemplateName"]
    for i in range(markets_to_create):
        new_wicket=None
        if wicket_count==0:
            new_wicket=i+1
            
        else:
            if not fow_markets.empty:
                new_wicket=int(fow_markets["wrWicketNo"].max())+1
        
            else:
                new_wicket=wicket_count+market_template_result["wrHowManyOpenMarkets"]
        fow_market_name = market_name.format(wicket=f"{new_wicket}{common.ordinal_suffix(new_wicket)}")
        team_name=common.get_commentary_teams(commentary_id,1)
        fow_market_name= fow_market_name + " - "+team_name[1]
        fow_market=check_existing_fow_partnership_market(commentary_id,commentary_team, fow_market_name,WICKET)
        #if fow_market is not None:
        #    return fow_market
        #else:
        if fow_market is None:    
            with get_db_session() as session:
        
                
                line_odd=0
                time_now = datetime.now()
                market_template_result["wrPredefinedValue"] =predefined
                current_innings = common.get_current_innings(commentary_id)
                if status == OPEN:            
                    new_fow_event_query = text('INSERT INTO "tblEventMarkets" ("wrCommentaryId", "wrEventRefID", "wrTeamID", "wrInningsID", "wrMarketName", "wrMargin", "wrStatus", "wrIsPredefineMarket", "wrIsOver", "wrOver", "wrIsPlayer", "wrPlayerID", "wrIsAutoCancel", "wrAutoOpenType", "wrAutoOpen", "wrAutoCloseType", "wrBeforeAutoClose", "wrAutoSuspendType", "wrBeforeAutoSuspend", "wrIsBallStart", "wrIsAutoResultSet", "wrAutoResultType", "wrAutoResultafterBall", "wrAfterWicketAutoSuspend", "wrAfterWicketNotCreated", "wrIsActive", "wrIsAllow", "wrOpenTime", "wrLastUpdate", "wrMarketTypeCategoryId", "wrRateSource","wrMarketTypeId","wrMarketTemplateId","wrCreateType","wrTemplateType","wrDelay", "wrCreate","wrCreateRefId","wrOpenRefId","wrActionType", "wrOpenOdds","wrMinOdds","wrMaxOdds", "wrLineType", "wrDefaultBackSize", "wrDefaultLaySize","wrDefaultIsSendData", "wrRateDiff", "wrPredefinedValue", "wrWicketNo", "wrIsResult") VALUES (:commentary_id, :event_id, :team_id, :innings_id, :market_name, :margin, :status, :is_predefine_market, :is_over, :over, :is_player, :player_id, :is_auto_cancel, :auto_open_type, :auto_open, :auto_close_type, :before_auto_close, :auto_suspend_type, :before_auto_suspend, :is_ball_start, :is_auto_result_set, :auto_result_type, :auto_result_after_ball, :after_wicket_auto_suspend, :after_wicket_not_created, :is_active, :is_allow, :open_time, :last_update, :market_type_category_id, 1,:market_type_id,:market_template_id,:create_type,:template_type,:delay, :create,:create_ref_id,:open_ref_id,:action_type, :open_odd,:min_odd, :max_odd, :line_type, :default_back_size, :default_lay_size,:default_is_send_data, :rate_diff,:predefined_value, :wicket_no, :is_result) RETURNING "wrID"')
                    result = session.execute(new_fow_event_query, { 'commentary_id': int(commentary_id), 'event_id': str(event_id), 'team_id': int(commentary_team),'innings_id':int(current_innings), 'market_name': str(fow_market_name), 'margin': float(market_template_result["wrMargin"]), 'status': int(status), 'is_predefine_market': bool(market_template_result['wrIsPredefineMarket']), 'is_over': bool(market_template_result['wrIsOver']), 'over': int(0), 'is_player': True, 'player_id': 0, 'is_auto_cancel': bool(market_template_result['wrIsAutoCancel']), 'auto_open_type': int(market_template_result['wrAutoOpenType']), 'auto_open': float(market_template_result['wrAutoOpen']), 'auto_close_type': int(market_template_result['wrAutoCloseType']), 'before_auto_close': float(market_template_result['wrBeforeAutoClose']), 'auto_suspend_type': int(market_template_result['wrAutoSuspendType']), 'before_auto_suspend': float(market_template_result['wrBeforeAutoSuspend']), 'is_ball_start': bool(market_template_result['wrIsBallStart']), 'is_auto_result_set': bool(market_template_result['wrIsAutoResultSet']), 'auto_result_type': int(market_template_result['wrAutoResultType']), 'auto_result_after_ball': float(market_template_result['wrAutoResultafterBall']), 'after_wicket_auto_suspend': int(market_template_result['wrAfterWicketAutoSuspend']), 'after_wicket_not_created': int(market_template_result['wrAfterWicketNotCreated']), 'is_active': bool(market_template_result['wrIsActive']), 'is_allow': bool(market_template_result['wrIsDefaultBetAllowed']), 'open_time': time_now, 'last_update': time_now, 'market_type_category_id': int(market_template_result["wrMarketTypeCategoryId"]), 'market_type_id': int(market_template_result["wrMarketTypeId"]), 'market_template_id': int(market_template_result["wrID"]), 'create_type': int(market_template_result["wrCreateType"]), 'template_type': int(market_template_result["wrTemplateType"]), 'delay': int(market_template_result["wrDelay"]), 'create': float(market_template_result["wrCreate"]), 'create_ref_id': int(market_template_result["wrCreateRefId"]) if market_template_result["wrCreateRefId"] is not None else None, 'open_ref_id': int(market_template_result["wrOpenRefId"]) if market_template_result["wrOpenRefId"] is not None else None, 'action_type': int(market_template_result["wrActionType"]), 'open_odd': line_odd, 'min_odd': line_odd, 'max_odd': line_odd, 'line_type': int(market_template_result["wrLineType"]), 'default_back_size': int(market_template_result["wrDefaultBackSize"]), 'default_lay_size': int(market_template_result["wrDefaultLaySize"]), 'default_is_send_data': bool(market_template_result["wrDefaultIsSendData"]), 'rate_diff': int(market_template_result["wrRateDiff"]), 'predefined_value': float(market_template_result["wrPredefinedValue"]), "wicket_no":int(new_wicket), 'is_result':bool(market_template_result["wrIsDefaultSetResult"]) })
                else:
                    new_fow_event_query = text('INSERT INTO "tblEventMarkets" ("wrCommentaryId", "wrEventRefID", "wrTeamID", "wrInningsID", "wrMarketName", "wrMargin", "wrStatus", "wrIsPredefineMarket", "wrTemplateType", "wrIsOver", "wrOver", "wrIsPlayer", "wrPlayerID", "wrIsAutoCancel", "wrAutoOpenType", "wrAutoOpen", "wrAutoCloseType", "wrBeforeAutoClose", "wrAutoSuspendType", "wrBeforeAutoSuspend", "wrIsBallStart", "wrIsAutoResultSet", "wrAutoResultType", "wrAutoResultafterBall", "wrAfterWicketAutoSuspend", "wrAfterWicketNotCreated", "wrIsActive", "wrIsAllow", "wrLastUpdate", "wrMarketTypeCategoryId", "wrRateSource","wrMarketTypeId","wrMarketTemplateId","wrCreateType","wrDelay", "wrCreate","wrCreateRefId","wrOpenRefId","wrActionType", "wrOpenOdds","wrMinOdds","wrMaxOdds","wrLineType", "wrDefaultBackSize", "wrDefaultLaySize","wrDefaultIsSendData", "wrRateDiff", "wrPredefinedValue", "wrWicketNo", "wrIsResult") VALUES (:commentary_id, :event_id, :team_id, :innings_id, :market_name, :margin, :status, :is_predefine_market, :template_type, :is_over, :over, :is_player, :player_id, :is_auto_cancel, :auto_open_type, :auto_open, :auto_close_type, :before_auto_close, :auto_suspend_type, :before_auto_suspend, :is_ball_start, :is_auto_result_set, :auto_result_type, :auto_result_after_ball, :after_wicket_auto_suspend, :after_wicket_not_created, :is_active, :is_allow, :last_update, :market_type_category_id, 1,:market_type_id,:market_template_id,:create_type,:delay, :create,:create_ref_id,:open_ref_id,:action_type, :open_odd,:min_odd, :max_odd, :line_type, :default_back_size, :default_lay_size,:default_is_send_data, :rate_diff, :predefined_value, :wicket_no, :is_result) RETURNING "wrID"')
                    result = session.execute(new_fow_event_query, { 'commentary_id': int(commentary_id), 'event_id': str(event_id), 'team_id': int(commentary_team), 'innings_id':int(current_innings),'market_name': str(fow_market_name), 'margin': float(market_template_result["wrMargin"]), 'status': int(status), 'is_predefine_market': bool(market_template_result['wrIsPredefineMarket']), 'template_type': int(market_template_result['wrTemplateType']), 'is_over': bool(market_template_result['wrIsOver']), 'over': int(0), 'is_player': True, 'player_id': 0, 'is_auto_cancel': bool(market_template_result['wrIsAutoCancel']), 'auto_open_type': int(market_template_result['wrAutoOpenType']), 'auto_open': float(market_template_result['wrAutoOpen']), 'auto_close_type': int(market_template_result['wrAutoCloseType']), 'before_auto_close': float(market_template_result['wrBeforeAutoClose']), 'auto_suspend_type': int(market_template_result['wrAutoSuspendType']), 'before_auto_suspend': float(market_template_result['wrBeforeAutoSuspend']), 'is_ball_start': bool(market_template_result['wrIsBallStart']), 'is_auto_result_set': bool(market_template_result['wrIsAutoResultSet']), 'auto_result_type': int(market_template_result['wrAutoResultType']), 'auto_result_after_ball': float(market_template_result['wrAutoResultafterBall']), 'after_wicket_auto_suspend': int(market_template_result['wrAfterWicketAutoSuspend']), 'after_wicket_not_created': int(market_template_result['wrAfterWicketNotCreated']), 'is_active': bool(market_template_result['wrIsActive']), 'is_allow': bool(market_template_result['wrIsDefaultBetAllowed']), 'last_update': time_now, 'market_type_category_id': int(market_template_result["wrMarketTypeCategoryId"]), 'market_type_id': int(market_template_result["wrMarketTypeId"]), 'market_template_id': int(market_template_result["wrID"]), 'create_type': int(market_template_result["wrCreateType"]), 'delay': int(market_template_result["wrDelay"]), 'create': float(market_template_result["wrCreate"]), 'create_ref_id': int(market_template_result["wrCreateRefId"]) if market_template_result["wrCreateRefId"] is not None else None, 'open_ref_id': int(market_template_result["wrOpenRefId"]) if market_template_result["wrOpenRefId"] is not None else None, 'action_type': int(market_template_result["wrActionType"]), 'open_odd': line_odd, 'min_odd': line_odd, 'max_odd': line_odd, 'line_type': int(market_template_result["wrLineType"]), 'default_back_size': int(market_template_result["wrDefaultBackSize"]), 'default_lay_size': int(market_template_result["wrDefaultLaySize"]), 'default_is_send_data': bool(market_template_result["wrDefaultIsSendData"]), 'rate_diff': int(market_template_result["wrRateDiff"]), 'predefined_value': float(market_template_result["wrPredefinedValue"]), "wicket_no":int(new_wicket), 'is_result':bool(market_template_result["wrIsDefaultSetResult"]) })
                event_market_id = result.fetchone()[0]
        
                LOG.info("Insert Success in the player event market %s", event_market_id)
                session.commit()
                #row = { "wrID":event_market_id, "wrCommentaryId":  commentary_id, "wrEventRefID":  event_id, "wrTeamID":  commentary_team, "wrInningsID":current_innings,"wrMarketName": fow_market_name, "wrMargin": market_template_result["wrMargin"], "wrStatus": status, "wrIsPredefineMarket": market_template_result['wrIsPredefineMarket'], "wrIsOver": bool(market_template_result['wrIsOver']), "wrOver": market_template_result['wrOver'], "wrIsPlayer": True, "wrPlayerID": 0, "wrIsAutoCancel": market_template_result['wrIsAutoCancel'], "wrAutoOpenType": market_template_result['wrAutoOpenType'], "wrAutoOpen": market_template_result['wrAutoOpen'], "wrAutoCloseType": market_template_result['wrAutoCloseType'], "wrBeforeAutoClose": market_template_result['wrBeforeAutoClose'], "wrAutoSuspendType": market_template_result['wrAutoSuspendType'], "wrBeforeAutoSuspend": market_template_result['wrBeforeAutoSuspend'], "wrIsBallStart": market_template_result['wrIsBallStart'], "wrIsAutoResultSet": market_template_result['wrIsAutoResultSet'], "wrAutoResultType": market_template_result['wrAutoResultType'], "wrAutoResultafterBall": market_template_result['wrAutoResultafterBall'], "wrAfterWicketAutoSuspend": market_template_result['wrAfterWicketAutoSuspend'], "wrAfterWicketNotCreated": market_template_result['wrAfterWicketNotCreated'], "wrIsActive": market_template_result['wrIsActive'], "wrIsAllow": bool(market_template_result['wrIsDefaultBetAllowed']), "wrOpenTime": time_now, "wrLastUpdate": time_now, "wrMarketTypeCategoryId": market_template_result["wrMarketTypeCategoryId"], "wrMarketTypeId": market_template_result["wrMarketTypeId"], "wrMarketTemplateId": market_template_result["wrID"], "wrCreateType": market_template_result["wrCreateType"], "wrTemplateType": market_template_result["wrTemplateType"], "wrDelay": market_template_result["wrDelay"], "wrCreate": market_template_result["wrCreate"], "wrCreateRefId": market_template_result["wrCreateRefId"], "wrOpenRefId": market_template_result["wrOpenRefId"], "wrActionType": market_template_result["wrActionType"], "wrOpenOdds": line_odd, "wrMinOdds": line_odd, "wrMaxOdds": line_odd, "wrLineType": market_template_result["wrLineType"], "wrDefaultBackSize": market_template_result["wrDefaultBackSize"], "wrDefaultLaySize": market_template_result["wrDefaultLaySize"], "wrDefaultIsSendData": market_template_result["wrDefaultIsSendData"], "wrRateDiff": market_template_result["wrRateDiff"],"wrPredefinedValue":market_template_result["wrPredefinedValue"],"wrSettledTime":None,"wrCloseTime":None , "wrWicketNo":new_wicket ,"player_score":0, "suspend_over":0,"close_over":0 }
                #df=pd.DataFrame([row])
                df= pd.read_sql_query(text('select * from "tblEventMarkets" where "wrID"=:id'), session.bind, params={"id":event_market_id})

                if key in LD_FOW_MARKETS:
                    fow_market=LD_FOW_MARKETS[f"{commentary_id}_{commentary_team}"]
                print("before merging the fow are ", fow_market)
                print("before merging fetched row is ", df)
                df = df.assign(
                    player_score=0,
                    suspend_over=0,
                    close_over=0
                    
                )
                fow_market = pd.concat([fow_market, df], ignore_index=True)
                fow_market=fow_market.fillna(0)
                #LD_PLAYER_MARKETS[f"{commentary_id}_{commentary_team}"]=player_markets
                
                
                rateDiff=market_template_result["wrRateDiff"]
                
                wrRunner = fow_market_name
                selection_id = f"{event_market_id}01"
                update_time = datetime.now()
                #if(lineType==STATICLINE):
                #    wrBackPrice=predicted_player_score
                #    wrLayPrice=predicted_player_score
                #elif(lineType==DYNAMICLINE):
                wrBackPrice = round(predefined) + int(rateDiff)
                wrLayPrice=round(predefined)
                wrBackSize=int(market_template_result["wrDefaultBackSize"])
                wrLaySize=int(market_template_result["wrDefaultLaySize"])
                margin=1+(float(df["wrMargin"].iloc[0])/100)
                over_value=0
                 
                under_value=0
                
                
            
                runner_query = text('''
                    INSERT INTO "tblMarketRunners" (
                        "wrEventMarketId", "wrRunner", "wrLine", "wrSelectionId", "wrLastUpdate",
                        "wrSelectionStatus", "wrBackPrice", "wrLayPrice", "wrBackSize", "wrLaySize", "wrOverRate", "wrUnderRate"
                    )
                    VALUES (:event_market_wrId, :wrRunner, :predicted_player_score, :selection_id, :update_time,
                            :status, :wrBackPrice, :wrLayPrice, :wrBackSize, :wrLaySize, :over_rate, :under_rate)
                    RETURNING "wrRunnerId"
                ''')
                
                with get_db_session() as session:
                    result = session.execute(runner_query, {
                        'event_market_wrId': event_market_id,
                        'wrRunner': wrRunner,
                        'predicted_player_score': predefined,
                        'selection_id': selection_id,
                        'update_time': update_time,
                        'status': status,
                        'wrBackPrice': wrBackPrice,
                        'wrLayPrice': wrLayPrice,
                        'wrBackSize': wrBackSize,
                        'wrLaySize': wrLaySize,
                        'under_rate':under_value,
                        'over_rate':over_value
                    })
                    runner_id = result.fetchone()[0]
                    LOG.info("Insert Success in the player boundary event runner market %s", runner_id)
                    session.commit()
                
                LD_FOW_MARKETS[f"{commentary_id}_{commentary_team}"]= fow_market
    return LD_FOW_MARKETS[f"{commentary_id}_{commentary_team}"]

def process_fow_markets(current_ball, commentary_id, current_score, commentary_team, match_type_id, event_id, market_template, ball_by_ball_id,remaining_wickets, card, current_innings, target, remainings_balls, total_overs):
    print("starting time for fow is", time.time())

    global LD_FOW_MARKETS, LD_DEFAULT_VALUES, LD_DECK
    stime=time.time()
    key = f"{commentary_id}_{commentary_team}"
    all_fow_event_markets = pd.DataFrame()
    runner_data = []
    event_data = []
    market_datalog = []
    socket_data = []
    market_template_row = market_template.iloc[0]
    market_name = market_template_row["wrTemplateName"]
    new_wicket = None
    is_create = False

    if key in LD_FOW_MARKETS:
        all_fow_event_markets = LD_FOW_MARKETS[key]
    
    player_wicket_df = get_wicket_player_details(commentary_id, commentary_team)
    total_wicket = len(player_wicket_df)
    new_wicket = total_wicket + market_template_row["wrHowManyOpenMarkets"] if total_wicket > 0 else total_wicket + 1

    fow_market_name = market_name.format(wicket=f"{new_wicket}{common.ordinal_suffix(new_wicket)}")
    team_name = common.get_commentary_teams(commentary_id,1)
    fow_market_name = fow_market_name + " - " + team_name[1]
    print("the name of market is ", fow_market_name)
    if (key not in LD_FOW_MARKETS) or (not all_fow_event_markets.empty and fow_market_name not in all_fow_event_markets["wrMarketName"].values) or (all_fow_event_markets.empty):
        create_type_id = market_template_row["wrCreateType"]
        if create_type_id == 1:
            with get_db_session() as session:
                query = text('SELECT b."wrOverCount", w."wrBatterId" FROM "tblCommentaryWickets" w '
                             'INNER JOIN "tblCommentaryBallByBalls" b '
                             'ON w."wrCommentaryBallByBallId"=b."wrCommentaryBallByBallId" '
                             'WHERE w."wrCommentaryId"=:commentary_id AND w."wrTeamId"=:team_id ORDER BY w."wrCommentaryBallByBallId" DESC')
                wickets = pd.read_sql_query(query, session.bind, params={"commentary_id": commentary_id, "team_id": commentary_team})
                if wickets.empty:
                    if ((key not in LD_FOW_MARKETS ) or (key in LD_FOW_MARKETS  and all_fow_event_markets.empty)):
                        autoCreateBall = market_template_row["wrCreate"]
                        if current_ball < float(autoCreateBall):
                            print("reached to return")
                            #return {"status": False, "msg": f"AutoStart ball is yet to start. Current ball {current_ball} is behind auto-create ball {autoCreateBall}", "data": None}
                            is_create = False
                        else:
                            is_create = True
                else:
                    last_wicket = wickets["wrOverCount"].iloc[0]
                    last_wicket_balls = common.overs_to_balls(last_wicket, match_type_id)
                    create_balls = last_wicket_balls + market_template_row["wrCreate"] * 10
                    autoCreateBall = int(create_balls / 6) + (create_balls % 6) / 10
                    if current_ball >= float(autoCreateBall):
                        is_create = True
        print("the is create is ", is_create)
        if new_wicket > int(market_template_row["wrAfterWicketNotCreated"]) or current_ball >= float(market_template_row["wrBeforeAutoClose"]) :
            is_create = False

        autoOpenStatus = float(market_template_row["wrAutoOpen"])
        status = OPEN if autoOpenStatus <= current_ball else INACTIVE
        predefined_value = 20

        if is_create:
            fow_event_markets = create_fow_event_market(
                commentary_id,
                commentary_team,
                match_type_id,
                market_template_row,
                status,
                predefined_value,
                event_id,
                total_wicket,
                current_score
            )
            fow_event_markets = fow_event_markets.assign(player_score=0, suspend_over=0, close_over=0)
            all_fow_event_markets = fow_event_markets
        LD_FOW_MARKETS[key] = all_fow_event_markets

   # players_predefined = get_players_predefined(commentary_id, commentary_team)
    print("the sorting is ", all_fow_event_markets)
    all_fow_event_markets = all_fow_event_markets.sort_values(by="wrWicketNo").reset_index(drop=True)
    is_wicket = False
    
    
    total_overs=common.get_max_overs(commentary_id)
    innings_balls=common.overs_to_balls(total_overs,match_type_id)
    total_balls=common.overs_to_balls(current_ball,match_type_id)
    remainings_balls=innings_balls-total_balls
    print("the fow markets are ", all_fow_event_markets)
    deck=LD_DECK[key]
    for index, row in all_fow_event_markets.iterrows():
        print("before condition fow market is ",row["wrMarketName"])
        print("before fow suspend over is ",row["suspend_over"])
        print("before fow close over is ",row["close_over"])
        if row["wrStatus"] != SETTLED:
            suspend_balls = common.overs_to_balls(row["suspend_over"], match_type_id)
            close_balls = common.overs_to_balls(row["close_over"], match_type_id)
            current_over_balls = common.overs_to_balls(current_ball, match_type_id)

            market_runner = []
            is_update = False
            is_SendData = True
            predicted_value = fixed_line_value=over_value=under_value=back_price=lay_price=0
            lay_size = back_size=100
            selection_status = NOTCREATED
            market_wicket_freq = defaultdict(int)
            print("fow market is ",row["wrMarketName"])
            print("fow suspend over is ",row["suspend_over"])
            print("fow close over is ",row["close_over"])
            if row["wrWicketNo"] <= total_wicket and total_wicket != 0 and ((row["wrStatus"] not in (SUSPEND, CLOSE)) or (row["wrStatus"] == SUSPEND and suspend_balls == 0)):
                row["wrStatus"] = SUSPEND
                row["suspend_over"] = current_ball
                suspend_balls = common.overs_to_balls(row["suspend_over"], match_type_id)
                is_wicket = True
                selection_status = SUSPEND

            elif (total_wicket < row["wrWicketNo"] or total_wicket == 0) and row["wrStatus"] == SUSPEND:
                row["wrStatus"] = OPEN
                row["suspend_over"] = 0
                suspend_balls = common.overs_to_balls(row["suspend_over"], match_type_id)
                selection_status = OPEN

            elif current_over_balls >= suspend_balls + 2 and row["wrStatus"] == SUSPEND and suspend_balls > 0:
                print("setting close balls 1")
                row["wrStatus"] = CLOSE
                row["close_over"] = current_ball
                close_balls = common.overs_to_balls(row["close_over"], match_type_id)
                selection_status = CLOSE
                row["wrCloseTime"] = datetime.now().isoformat()

            elif current_ball >= row["wrAutoOpen"] and row["wrStatus"] == INACTIVE:
                row["wrStatus"] = OPEN
                selection_status = OPEN
                row["wrOpenTime"]=datetime.now().isoformat()

            if is_wicket:
                row["wrStatus"] = SUSPEND
                selection_status = SUSPEND


            print("th current balls is ",current_ball)
            print("before auto close is ", row["wrBeforeAutoClose"])
            if current_ball >= float(row["wrBeforeAutoClose"] ) and row["wrStatus"]!=CLOSE:
                print("setting close balls2")
                row["wrStatus"] = CLOSE
                row["close_over"] = current_ball
                suspend_balls = common.overs_to_balls(row["suspend_over"], match_type_id)
                close_balls = common.overs_to_balls(row["close_over"], match_type_id)
                row["wrCloseTime"] = datetime.now().isoformat()

        

            all_fow_event_markets.loc[index] = row

            if row["wrStatus"] != SETTLED:
                row["player_score"] = current_score
                margin = 1 + (float(row["wrMargin"]) / 100)
                simulations=0
                
                pred_over_sess_1, pred_over_sess_2, innings_run, fow, win_prob, lose_prob = prediction.cached_predictions(
                commentary_id, commentary_team, match_type_id, current_ball, current_score,
                remaining_wickets, card, current_innings, target, 0,0, remainings_balls, total_overs
                )
                print("fow predict is ", fow)
                print("innings_run predict is ", innings_run)
                predicted_value = fow
                
                
                #predicted_value=common.round_down(predicted_value)
                predicted_value=math.ceil(predicted_value)

                new_predicted_value = int(predicted_value) + 0.5

                over_value = margin / (1 + math.exp(-(predicted_value - new_predicted_value)))
                over_value = 1 / over_value

                under_value = margin / (1 + math.exp(predicted_value - new_predicted_value))
                under_value = 1 / under_value

                over_value = round(over_value, 2)
                under_value = round(under_value, 2)
                #lay_price = common.custom_round(predicted_value)
                lay_price=math.ceil(predicted_value)

                back_price = lay_price + row["wrRateDiff"]
                fixed_line_value = round(predicted_value, 1)
                lay_size = row["wrDefaultLaySize"]
                back_size = row["wrDefaultBackSize"]

                row["wrMinOdds"] = min(row["wrMinOdds"] or back_price, back_price)
                row["wrMaxOdds"] = max(row["wrMaxOdds"] or back_price, back_price)
                row["wrOpenOdds"] = row["wrOpenOdds"] or back_price
                
                
                if ( (row["wrStatus"] not in (CLOSE,SETTLED) and target is not None and target>0) and ( (fixed_line_value/(target-1)) >=0.95 ) ):
                    row["wrStatus"]= SUSPEND
                    selection_status=SUSPEND
                
                if (row["wrStatus"] not in (CLOSE,SETTLED) and  current_innings==1 and fow>innings_run):
                    row["wrStatus"]= SUSPEND
                    selection_status=SUSPEND
                    
                if row["wrStatus"] == CLOSE:
                    selection_status = CLOSE
                elif row["wrStatus"] == OPEN:
                    selection_status = OPEN
                    is_SendData = row["wrDefaultIsSendData"]
            print("the status is ", row["wrStatus"])
            print("after close over is ", row["close_over"])
            print("suspend over is ", row["suspend_over"])
            if (current_over_balls >= close_balls + row["wrAutoResultafterBall"] and row["wrStatus"] == CLOSE and row["suspend_over"] > 0) or (row["wrWicketNo"] <= total_wicket and total_wicket != 0 and current_ball >= float(row["wrBeforeAutoClose"]) and row["wrStatus"] == CLOSE and row["suspend_over"]==0):
                row["wrResult"] = common.markets_result_settlement(row, commentary_id, commentary_team, row["wrWicketNo"])
                row["wrStatus"] = SETTLED
                selection_status = SETTLED
                row["wrSettledTime"] = datetime.now().isoformat()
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
            all_fow_event_markets.loc[index] = row
            LD_FOW_MARKETS[key] = all_fow_event_markets
    if runner_data and market_datalog and event_data:
        runner_json = json.dumps(runner_data)
        market_datalog_json = json.dumps(market_datalog)
        eventmarket_json = json.dumps(event_data)
        common.send_data_to_socket_async(commentary_id, socket_data)
        common.update_database_async(runner_json, market_datalog_json, eventmarket_json)
    print("Execution time for fow is", time.time() - stime)
    print("closing time for fow is", time.time())


async def update_player_market_status(commentary_id,commentary_team,status):
    if commentary_team is None or commentary_team == 0:
        commentary_team = await common.get_commentary_team_from_db_async(commentary_id)
        if commentary_team is None:
            return
    category_ids = {
        # PLAYER: 'LD_PLAYER_MARKETS',
        # PLAYERBOUNDARIES:'LD_PLAYERBOUNDARY_MARKETS',
        # PLAYERBALLSFACED:'LD_PLAYERBALLSFACED_MARKETS',
        # WICKET:'LD_FOW_MARKETS',
        # PARTNERSHIPBOUNDARIES:'LD_PARTNERSHIPBOUNDARIES_MARKETS',
        # WICKETLOSTBALLS:'LD_WICKETLOSTBALLS_MARKETS'
       
    }
    
    socket_data = []
    data = []
    if status in {OPEN, SUSPEND}:
        for category_id, global_var_name in category_ids.items():
            global_dict = globals()[global_var_name]
            key=f"{commentary_id}_{commentary_team}"
            if key in global_dict:
           
                event_market=globals()[global_var_name][f"{commentary_id}_{commentary_team}"] 
            
                for index, row in event_market.iterrows():
                    try:
                        if (row["wrStatus"] == OPEN and status != OPEN and bool(row["wrIsBallStart"]) is True):
                            row["wrStatus"] = status
                            wrdata = json.loads(row["wrData"])
                            wrdata["status"] = status
                            #wrdata["isSendData"]=True
                            runner = wrdata["runner"][0]
                            runner["status"] = status
                            wrdata["runner"][0] = runner
                            row["wrData"] = json.dumps(wrdata)
                            row['wrIsSendData']=True
                            json_socket_data = common.convert_socket_data(row, wrdata["runner"])
                            socket_data.append(json_socket_data)
                            event_market.loc[index] = row
                            data.append({
                                "eventid": row["wrID"],
                                "status": status,
                                "data": row["wrData"],
                                "issenddata": True,
                                "lastupdate": datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")
                            })
        
                        elif (row["wrStatus"] == SUSPEND and status != SUSPEND and bool(row["wrIsBallStart"]) is True):

                            row["wrStatus"] = status
                            wrdata = json.loads(row["wrData"])
                            wrdata["status"] = status
                            #wrdata["isSendData"]= False if status == OPEN else True
                            runner = wrdata["runner"][0]
                            runner["status"] = status
                            wrdata["runner"][0] = runner
                            row["wrData"] = json.dumps(wrdata)
                            row['wrIsSendData']=False if status == OPEN else True
                            json_socket_data = common.convert_socket_data(row, wrdata["runner"])
                            socket_data.append(json_socket_data)
                            event_market.loc[index] = row
                            data.append({
                                "eventid": row["wrID"],
                                "status": status,
                                "data": row["wrData"],
                                "issenddata": False if status == OPEN else True,
                                "lastupdate": datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")
                            })
                    except Exception as e:
                        print(f"Error processing row {index}: {e}")
                        continue
                globals()[global_var_name][f"{commentary_id}_{commentary_team}"]=event_market
        if data:
            data_json = json.dumps(data)
            try:
                await common.execute_market_status_update_only_async(data_json)
            except Exception as e:
                print(f"Database update failed: {e}")
                return
    
            try:
                common.send_data_to_socket_async(commentary_id,socket_data)
            except Exception as e:
              print(f"Error sending data to socket: {e}")
      
def update_player_markets_line(commentary_id,commentary_team,players_data, fall_of_wicket_data, partnership_data, lostballs_data):
    try:
        category_ids = {

            WICKET:'LD_FOW_MARKETS'
        }
        for category_id, global_var_name in category_ids.items():
            global_dict = globals()[global_var_name]
            key=f"{commentary_id}_{commentary_team}"
            if key in global_dict:
           
                event_market=globals()[global_var_name][f"{commentary_id}_{commentary_team}"] 
                
                                
                if category_id==WICKET:
                    for item in fall_of_wicket_data:
                        for index,row in event_market.iterrows():
                            if(item["market_type_category_id"]==row["wrMarketTypeCategoryId"]  and item["market_id"]==row["wrID"] and row["wrStatus"] not in (CLOSE,SETTLED)):
                                row["wrIsAllow"]=item["is_allow"]
                                row["wrIsSendData"]=item["is_senddata"]
                                row["wrIsActive"]=item["is_active"]
                                row["wrData"]=item["data"]
                                row["wrRateDiff"]=item["rate_diff"]
                                row["wrDefaultLaySize"] = item["lay_size"]
                                row["wrDefaultBackSize"] = item["back_size"]
                                row["wrPredefinedValue"]=item["line_diff"]+row["wrPredefinedValue"]
                                print("the updated value is "+row["wrMarketName"], row["wrPredefinedValue"])
                                event_market.loc[index] = row
                            
                
                                
                globals()[global_var_name][f"{commentary_id}_{commentary_team}"] =event_market
        return {"status":True, "msg":""}
    except Exception as err:
        LOG.error("Error updating player markets line: %s", str(err))
        return {"status": False, "msg": str(err)}      
     



async def run(commentary_id,commentary_team,match_type_id, current_ball,current_score, event_id,partnership_details,ball_by_ball_id,remaining_wickets, card, current_innings, target):
    try:
        global LD_MARKET_TEMPLATE
        market_template=LD_MARKET_TEMPLATE[f"{commentary_id}_{commentary_team}"]

        fall_of_wicket_market=market_template[market_template['wrMarketTypeCategoryId'] == WICKET]
        total_overs= await common.get_max_overs_async(commentary_id)
        innings_balls=common.overs_to_balls(total_overs,match_type_id)
        total_balls=common.overs_to_balls(current_ball,match_type_id)
        remainings_balls=innings_balls-total_balls
        
        loop = asyncio.get_event_loop()
        tasks=[]
        
        
        if not fall_of_wicket_market.empty:
            tasks.append(loop.run_in_executor(executor, process_fow_markets, current_ball, commentary_id, current_score, commentary_team, match_type_id, event_id, fall_of_wicket_market, ball_by_ball_id,remaining_wickets, card, current_innings, target, remainings_balls, total_overs))
       
        if tasks:
            await asyncio.gather(*tasks)
        
        
        
    except Exception as err:
        print("Error ", err)
        traceback.print_exc()
        return {"status": False, "msg": str(err)}