from score.services.database.base import get_db_session 
from score.settings.base import DATA_TEMP_BASE_PATH
from sqlalchemy.sql import text
from sqlalchemy.exc import SQLAlchemyError
import pandas as pd
import datetime
import json
from score.services.score.config import OPEN,CLOSE,SETTLED,SUSPEND,OVERSESSION,WICKET,  INNINGSSCORE, CONNECT_SOCKET
import time
import math
import asyncio
from concurrent.futures import ThreadPoolExecutor

_db_thread_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="db_io")

from score.services.score.config import LD_OVERSESSION_MARKETS, LD_DEFAULT_VALUES, LD_OVER_BALLS,LD_FOW_MARKETS, LD_MARKET_TEMPLATE, LD_DECK, LD_INNINGSSCORE_MARKETS, LD_WINNER_MARKETS, LD_FULLDECK,LD_LASTDIGIT_MARKETS, LD_ODDEVEN_MARKETS, LD_CARDS_RECEIVED, queue, LD_STRIKE_TEAM


def get_commentary_teams(commentary_id, status):
    """Fetch the commentary teams based on the commentary ID."""
    commentary_team = []
    try:

        with get_db_session() as session:

            query = text('SELECT "wrTeamId", "wrShortName" FROM "tblCommentaryTeams" WHERE "wrCommentaryId" = :commentary_id AND "wrTeamStatus" = :status')
            
            result = session.execute(query, {"commentary_id": commentary_id,"status":status})
            commentary_team = [item for row in result.fetchall() for item in row]

    except SQLAlchemyError as e:
        print(f"An error occurred during the database operation: {e}")

    return commentary_team



def get_both_teams(commentary_id):
    """Fetch the commentary teams based on the commentary ID."""
    commentary_team = []
    try:

        with get_db_session() as session:

            query = text('SELECT "wrShortName" FROM "tblCommentaryTeams" WHERE "wrCommentaryId" = :commentary_id')
            
            result = session.execute(query, {"commentary_id": commentary_id})
            commentary_team = [item for row in result.fetchall() for item in row]

    except SQLAlchemyError as e:
        print(f"An error occurred during the database operation: {e}")

    return commentary_team

def get_current_innings(commentary_id):
    """Fetch the current innings based on the commentary ID."""
    current_innings = []
    try:
        with get_db_session() as session:
            query = text('SELECT "wrCurrentInnings" FROM "tblCommentaries" WHERE "wrCommentaryId" = :commentary_id')
            result = session.execute(query, {"commentary_id": commentary_id})
            data = result.fetchall()
            current_innings = [item for row in data for item in row]

    except SQLAlchemyError as e:
        print(f"An error occurred during the database operation: {e}")

    return current_innings[0]
def get_max_overs(commentary_id):
    query = text('SELECT "wrTeamMaxOver" FROM "tblCommentaryTeams" WHERE "wrCommentaryId"=:commentary_id')
    with get_db_session() as session:
        try:
            max_overs_df = pd.read_sql_query(query, session.bind, params={"commentary_id": commentary_id})
            return int(max_overs_df['wrTeamMaxOver'].iloc[0])
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
            return None

def get_column_names(table_name):
    """
    Retrieve column names for a given table using the current SQLAlchemy setup.
    """
    try:
        with get_db_session() as session:
            # Query to get column names from PostgreSQL's information_schema
            query = text("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = :table_name
            """)
            result = session.execute(query, {"table_name": table_name})
            # Extract column names from the result
            column_names = [row["column_name"] for row in result.mappings()]
            return column_names
    except SQLAlchemyError as e:
        print(f"Error retrieving column names: {e}")
        return []

def get_market_score(commentary_id, commentary_team, over, is_session):
    if is_session:
        query = text('SELECT ovr."wrTeamScore" FROM "tblOvers" ovr INNER JOIN "tblCommentaryTeams" ct ON ovr."wrCommentaryId" = ct."wrCommentaryId" WHERE ovr."wrCommentaryId" = :commentary_id AND ct."wrTeamId" = ovr."wrTeamId" AND ovr."wrOver" = :over AND ct."wrTeamId" = :commentary_team and ovr."wrIsDelete"=False')
    else:
        query = text('SELECT "wrTotalRun" FROM "tblOvers" ovr INNER JOIN "tblCommentaryTeams" ct ON ovr."wrCommentaryId" = ct."wrCommentaryId" WHERE ovr."wrCommentaryId" = :commentary_id AND ct."wrTeamId" = ovr."wrTeamId" AND ovr."wrOver" = :over AND ct."wrTeamId" = :commentary_team and ovr."wrIsDelete"=False')

    with get_db_session() as session:
        try:
            runs_df = pd.read_sql_query(query, session.bind, params={"commentary_id": commentary_id, "over": over - 1, "commentary_team":commentary_team})
            if not runs_df.empty:
                if is_session:
                    if runs_df['wrTeamScore'].iloc[0] is not None:
                        runs_arr = runs_df['wrTeamScore'].iloc[0].split('/')
                        total_score = int(runs_arr[0]) 
                    else:
                        return None
                else:
                    total_score = int(runs_df['wrTotalRun'].iloc[0])
            else:
                total_score=None
            return total_score
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
            return None

def to_boolean(value):
    if isinstance(value, str):
        value_lower = value.lower()
        if value_lower in ["true", "1"]:
            return True
        elif value_lower in ["false", "0"]:
            return False
        else:
            raise ValueError(f"Cannot convert {value} to boolean")
    return bool(value)


def get_balls_per_over(match_type_id):
    query = text('SELECT "wrBallsPerOver" FROM "tblMatchTypes" WHERE "wrMatchTypeId"=:match_type_id')
    with get_db_session() as session:
        try:
            balls_per_over_df = pd.read_sql_query(query, session.bind, params={"match_type_id": int(match_type_id)})
            return int(balls_per_over_df['wrBallsPerOver'].iloc[0])
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
            return None
        
def insert_logs(commentary_id, api, data):
    query = text('INSERT INTO "tblPythonLogs" ("wrCommentaryId", "wrApi", "wrData", "wrCreatedDate") VALUES (:commentary_id, :api, :data, :created_date)')
    with get_db_session() as session:
        try:
            session.execute(query, {
                "commentary_id": commentary_id,
                "api": api,
                "data": data,
                "created_date": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f+00")
            })
            session.commit()
        except SQLAlchemyError as e:
            print(f"Database insert failed: {e}")
            session.rollback()

def get_set_strike_team(commentary_id,commentary_team):
    global LD_STRIKE_TEAM
    LD_STRIKE_TEAM[f"{commentary_id}"]=commentary_team

async def insert_logs_async(commentary_id, api, data):
    """Non-blocking version of insert_logs for use in async endpoints."""
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(_db_thread_pool, insert_logs, commentary_id, api, data)

async def get_max_overs_async(commentary_id):
    """Non-blocking version of get_max_overs for use in async endpoints."""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(_db_thread_pool, get_max_overs, commentary_id)

def get_commentary_team_from_db(commentary_id):
    """Sync helper: fetch commentary team id from DB."""
    try:
        with get_db_session() as session:
            query = text('select "wrTeamId", "wrTeamScore" from "tblCommentaryTeams" where "wrCommentaryId" = :commentary_id and "wrTeamStatus" = 1')
            df = pd.read_sql(query, con=session.bind, params={"commentary_id": commentary_id})
            if not df.empty:
                return df['wrTeamId'][0]
    except SQLAlchemyError as e:
        print(f"Database query failed: {e}")
    return None

async def get_commentary_team_from_db_async(commentary_id):
    """Non-blocking version of get_commentary_team_from_db."""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(_db_thread_pool, get_commentary_team_from_db, commentary_id)

def execute_market_status_update(data_json, market_datalog_json):
    """Sync helper: execute update_market_status and insert_market_datalogs stored procedures."""
    with get_db_session() as session:
        try:
            query_update_status = text('CALL update_market_status(:data_json)')
            session.execute(query_update_status, {"data_json": data_json})
            query_market_datalogs = text('CALL insert_market_datalogs(:market_datalog_json)')
            session.execute(query_market_datalogs, {"market_datalog_json": market_datalog_json})
            session.commit()
        except SQLAlchemyError as e:
            print(f"Database update failed: {e}")
            session.rollback()
            raise

async def execute_market_status_update_async(data_json, market_datalog_json):
    """Non-blocking version of execute_market_status_update."""
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(_db_thread_pool, execute_market_status_update, data_json, market_datalog_json)

def execute_market_status_update_only(data_json):
    """Sync helper: execute update_market_status stored procedure only (no datalogs)."""
    with get_db_session() as session:
        try:
            query = text('CALL update_market_status(:data_json)')
            session.execute(query, {"data_json": data_json})
            session.commit()
        except SQLAlchemyError as e:
            print(f"Database update failed: {e}")
            session.rollback()
            raise

async def execute_market_status_update_only_async(data_json):
    """Non-blocking version of execute_market_status_update_only."""
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(_db_thread_pool, execute_market_status_update_only, data_json)

def execute_end_innings_status(data_json):
    """Sync helper: execute update_end_innings_status stored procedure."""
    with get_db_session() as session:
        try:
            session.execute(text('CALL update_end_innings_status(:data_json)'), {'data_json': data_json})
            session.commit()
        except SQLAlchemyError as e:
            print(f"Database update failed: {e}")
            session.rollback()
            raise

async def execute_end_innings_status_async(data_json):
    """Non-blocking version of execute_end_innings_status."""
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(_db_thread_pool, execute_end_innings_status, data_json)

def get_ball_by_ball_id(commentary_id, strike_team):
    query = text('SELECT "wrCommentaryBallByBallId" FROM "tblCommentaryBallByBalls" WHERE "wrCommentaryId"=:commentary_id AND "wrTeamId"=:strike_team ORDER BY "wrCommentaryBallByBallId" DESC LIMIT 1')
    
    with get_db_session() as session:
        try:
            result = pd.read_sql_query(query, session.bind, params={"commentary_id": commentary_id, "strike_team": strike_team})
            if not result.empty:
                return int(result['wrCommentaryBallByBallId'].iloc[0])
            else:
                return None  # Handle the case where no results are found
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
            return None

def overs_to_balls(value,match_type_id):
    global LD_OVER_BALLS
    #balls_per_over=get_balls_per_over(match_type_id)
    balls_per_over=LD_OVER_BALLS[f"{match_type_id}"]
    if(int(value)==0):
        total_balls=int(value*10)
    else:
        total_balls=int((round((value-int(value)),1)*10)+(int(value)*balls_per_over))
    
    return total_balls

def balls_to_overs(value,match_type_id):
    global LD_OVER_BALLS
    balls_per_over=LD_OVER_BALLS[f"{match_type_id}"]
    if int(value)==0:
        return 0.0
    else:
        over=((value-balls_per_over)/balls_per_over)+balls_per_over/10    
        return over

def update_database_async(runner_json,market_datalog_json,eventmarket_json):
    with get_db_session() as session:
        query = text('CALL update_prediction(:runner_json, :market_datalog_json, :eventmarket_json)')
        
        session.execute(query, {
            "runner_json": runner_json,
            "market_datalog_json": market_datalog_json,
            "eventmarket_json": eventmarket_json
        })
        
        session.commit()

def send_data_to_socket_async(commentary_id,marketData):
    if CONNECT_SOCKET:
        print("sending data to socket is ", marketData)
    
        data={
                "commentaryId":commentary_id,
                "marketData":marketData
            
            }
        
        queue.put(data)

# def send_data_to_socket(data, retries=3,delay=0.1):
#     for attempt in range(retries):
#         try:
#             print("socket sedning starting time is ",time.time())

#             # Emit data to the socket
#             sio.emit('updatedEventMarket', data)
#             print("Data sent successfully")
#             return  # Exit if successful
#         except Exception as e:
#             print(f"Attempt {attempt + 1} failed: {e}")
#             if attempt < retries - 1:
#                 time.sleep(delay)  # Wait before retrying
#     print("All attempts to send data failed.")

# def send_data_to_socket(socket_index, market_data):
#     """
#     Send data using a specific socket connection.
#     """
#     sio = sockets[socket_index]
#     print(f"sending [Socket {socket_index}] starting time is ", time.time())
#     try:
#         sio.emit('updatedEventMarket', market_data)
#         print(f"[Socket {socket_index}] Data sent successfully")
#     except Exception as e:
#         print(f"[Socket {socket_index}] Failed to send data: {e}")

    
def convert_runner_data(row):
    market_runner_row=None
    if isinstance(row, pd.DataFrame):
        market_runner_row = row.iloc[0]
    else:
        # If a single row is passed
        market_runner_row = row
        
    market_runner = [{
        #"eventmarketid": int(market_runner_row['wrEventMarketId'].iloc[0]),
        "runnerId": int(market_runner_row['wrRunnerId']),
        "status": int(market_runner_row['wrSelectionStatus']),
        "runner": market_runner_row['wrRunner'],
        "line": float(market_runner_row['wrLine']),  
        "overRate": float(market_runner_row['wrOverRate']),      
        "underRate": float(market_runner_row['wrUnderRate']), 
        "backPrice": float(market_runner_row['wrBackPrice']),  
        "layPrice": float(market_runner_row['wrLayPrice']),  
        "backSize": float(market_runner_row['wrBackSize']),
        "laySize": float(market_runner_row['wrLaySize']),
        #"lastUpdate": str(market_runner_row['wrLastUpdate'].iloc[0])
        
        
    }]

    return market_runner
    #market_runner_data = json.dumps(market_runner, indent=2)
def convert_event_market(event_market_row,market_runner):
    event_market_data = {
        "marketId": event_market_row['wrID'],
        "eventId": str(event_market_row['wrEventRefID']),
        "marketName": event_market_row['wrMarketName'],
        "status": int(event_market_row['wrStatus']),  
        "isActive": to_boolean(event_market_row['wrIsActive']), 
        "isAllow": to_boolean(event_market_row['wrIsAllow']),
        "runner":market_runner 
    }
    json_data = json.dumps(event_market_data , indent=2)
    return json_data 

def convert_socket_data(event_market_row,market_runner,ball_by_ball_id=0):
    event_market_data = {
        "marketId": event_market_row['wrID'],
        "commentaryId":event_market_row['wrCommentaryId'],
        "marketTypeCategoryId":event_market_row['wrMarketTypeCategoryId'],
        #"ballByBallId":get_ball_by_ball_id(event_market_row['wrCommentaryId'],event_market_row['wrTeamID']),
        #"ballByBallId":int(event_market_row["ballbyballid"]) if event_market_row['wrMarketTypeCategoryId'] not in (PLAYER,PLAYERBOUNDARIES, PLAYERBALLSFACED,WICKET,PARTNERSHIPBOUNDARIES,WICKETLOSTBALLS) else ball_by_ball_id,
        "ballByBallId":int(ball_by_ball_id) ,

        "eventId": event_market_row['wrEventRefID'],
        "marketName": event_market_row['wrMarketName'],
        "status": event_market_row['wrStatus'],  
        "isActive": to_boolean(event_market_row['wrIsActive']), 
        "isSendData": to_boolean(event_market_row['wrIsSendData']), 
        "isAllow": to_boolean(event_market_row['wrIsAllow']),
        "teamId":event_market_row["wrTeamID"],
        "margin":float(event_market_row["wrMargin"]),
        "over":event_market_row["wrOver"],
        "inningsId":event_market_row["wrInningsID"],
        "lineRatio":event_market_row["wrLineRatio"] if event_market_row['wrMarketTypeCategoryId'] !=WICKET else 0,
        "marketTypeId":event_market_row["wrMarketTypeId"],
        "lineType":int(event_market_row["wrLineType"]),
        "rateDiff":int(event_market_row["wrRateDiff"]),
        "predefinedValue":round(float(event_market_row["wrPredefinedValue"]),2),
        "playerScore":int(event_market_row["player_score"]) if event_market_row['wrMarketTypeCategoryId'] ==WICKET else 0,
        "isInningRun":to_boolean(event_market_row["wrIsInningRun"]) if event_market_row['wrMarketTypeCategoryId'] is not None else False, 
        "playerId": None,
        "wicketNo":int(event_market_row["wrWicketNo"]) if event_market_row['wrMarketTypeCategoryId'] ==WICKET and event_market_row["wrWicketNo"] is not None else None,
        "runner":market_runner 
    }
    json_data = json.dumps(event_market_data , indent=2)
    return json_data 

def fetch_runner_data(selection_status, row):
    import traceback
    try:
        market_runner_row = pd.DataFrame()
        if selection_status == CLOSE:
            with get_db_session() as session:
                query = text(
                    'SELECT "wrRunnerId","wrRunner","wrSelectionStatus" '
                    'FROM "tblMarketRunners" '
                    'WHERE "wrEventMarketId" = :wr_event_market_id '
                    'AND "wrSelectionStatus" IN :status_list'
                )
                params = {
                    "wr_event_market_id": row['wrID'],
                    "status_list": tuple([OPEN, SUSPEND])
                }
                market_runner_row = pd.read_sql(query, con=session.bind, params=params)
        elif selection_status == SETTLED:
            with get_db_session() as session:
                query = text(
                    'SELECT "wrRunnerId","wrRunner","wrSelectionStatus" '
                    'FROM "tblMarketRunners" '
                    'WHERE "wrEventMarketId" = :wr_event_market_id '
                    'AND "wrSelectionStatus" = :close_status'
                )
                params = {
                    "wr_event_market_id": row['wrID'],
                    "close_status": CLOSE
                }
                market_runner_row = pd.read_sql(query, con=session.bind, params=params)
        else:
            with get_db_session() as session:
                query = text(
                    'SELECT "wrRunnerId","wrRunner","wrSelectionStatus" '
                    'FROM "tblMarketRunners" '
                    'WHERE "wrEventMarketId" = :wr_event_market_id '
                    'AND "wrSelectionStatus" NOT IN :status_list'
                )
                params = {
                    "wr_event_market_id": row['wrID'],
                    "status_list": tuple([CLOSE, SETTLED])
                }
                market_runner_row = pd.read_sql(query, con=session.bind, params=params)
                print("runner row is ", market_runner_row)
        return market_runner_row
    except Exception as e:
        print("Exception occurred:", str(e))
        print(traceback.format_exc())
        return pd.DataFrame()




def parse_event_data(row, json_event_data, is_senddata):
    def format_timestamp(value):
        """Convert timestamp to a valid format or return None if NaT."""
        if pd.isna(value) or value in ("NaT","nan"):
            return None
        elif isinstance(value, pd.Timestamp):
            return value.strftime("%Y-%m-%dT%H:%M:%S.%f+00")
        elif isinstance(value, str):
            return value  # Assuming the string is already a valid timestamp
        else:
            return None

    data = {
        "wrID": row["wrID"],
        "wrData": json_event_data,
        "wrIsSendData": is_senddata,
        "wrStatus": int(row["wrStatus"]),
        "wrResult": int(row["wrResult"]) if row["wrStatus"] == SETTLED else None,
        "wrCloseTime": format_timestamp(row["wrCloseTime"]),
        "wrOpenTime": format_timestamp(row["wrOpenTime"]),
        "wrSettledTime": format_timestamp(row["wrSettledTime"]),
        "wrOpenOdds": row["openvalue"] if row['wrMarketTypeCategoryId'] not in {WICKET} else row["wrOpenOdds"],
        "wrMinOdds": row["minodds"] if row['wrMarketTypeCategoryId'] not in {WICKET} else row["wrMinOdds"],
        "wrMaxOdds": row["maxodds"] if row['wrMarketTypeCategoryId'] not in {WICKET} else row["wrMaxOdds"],
        "wrPredefinedValue": row["wrPredefinedValue"],
        "wrIsResult": bool(row["wrIsResult"]) if int(row["wrStatus"]) == SETTLED else False
    }
    return data



def markets_result_settlement(row,commentary_id,commentary_team, partnership_no=0,is_end_innings_result=False):
    query_fall_of_wcket=text('SELECT w."wrTeamScore" as wrTeamScore, w.*, w."wrWicketCount" as wrWicketCount, w."wrCommentaryBallByBallId" as wrCommentaryBallByBallId, b."wrOverCount" as wrOverCount FROM "tblCommentaryWickets" w JOIN "tblCommentaryBallByBalls" b ON w."wrCommentaryBallByBallId" = b."wrCommentaryBallByBallId" WHERE w."wrCommentaryId" = :commentary_id and b."wrTeamId"=:team_id AND "wrWicketCount"=:wicket_no and w."wrIsDeletedStatus"=False ORDER BY b."wrOverCount" ASC')
    result=0
    
    with get_db_session() as session:
        
        if row["wrMarketTypeCategoryId"] in (OVERSESSION,INNINGSSCORE):
            if is_end_innings_result:
                result=team_total_score(commentary_id,commentary_team)
            else:
                result=get_market_score(commentary_id,commentary_team,int(row["wrOver"]),True)
       
                
        elif row["wrMarketTypeCategoryId"]==WICKET:
            df = pd.read_sql(query_fall_of_wcket, session.bind, params={"commentary_id":commentary_id, "team_id": commentary_team, "wicket_no":int(partnership_no)})
            result=int(df["wrteamscore"].iloc[0]) if not df.empty and df['wrovercount'].iloc[0] is not None else 0 
        
       

    return result

def team_total_score(commentary_id,commentary_team):
    query=text('SELECT ovr."wrTeamScore"  FROM "tblOvers" ovr INNER JOIN "tblCommentaryTeams" ct ON ovr."wrCommentaryId" = ct."wrCommentaryId" WHERE ovr."wrCommentaryId" = :commentary_id AND ct."wrTeamId" = ovr."wrTeamId"  AND ct."wrTeamId" = :commentary_team and ovr."wrIsDelete"=FALSE ORDER BY "wrOver" DESC;')
    with get_db_session() as session:
        try:
            runs_df = pd.read_sql_query(query, session.bind, params={"commentary_id": commentary_id, "commentary_team":commentary_team})
            if runs_df.empty:
                return None
            if runs_df['wrTeamScore'].iloc[0] is not None:
                total_score = runs_df['wrTeamScore'].iloc[0].split('/')
             
                return int(total_score[0])
            else:
                return None
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
            return None  
   
def get_mid_over_runs(commentary_id, team_id, over):
    query=text('Select "wrTeamScore" from "tblCommentaryBallByBalls" where "wrOverCount"=:over and "wrCommentaryId"=:commentary_id and "wrTeamId"=:team_id AND "wrIsDeletedStatus"=False and "wrBall_IsCount"=True' )
    with get_db_session() as session:
        try:
            runs_df = pd.read_sql_query(query, session.bind, params={"over":over,"commentary_id": commentary_id, "team_id":team_id})
            print(runs_df)
            if runs_df.empty:
                return None
            if runs_df['wrTeamScore'].iloc[0] is not None:
                total_score = runs_df['wrTeamScore'].iloc[0]
                
                return int(total_score)
            else:
                return None
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
            return None  
def get_current_balls(commentary_id, team_id, match_type_id):
    query=text('SELECT "wrOverCount","wrTeamWicket" FROM "tblCommentaryBallByBalls" WHERE "wrCommentaryId"=:commentary_id and "wrTeamId"=:team_id AND "wrIsDeletedStatus"=False and "wrBall_IsCount"=True ORDER BY "wrCommentaryBallByBallId" DESC LIMIT 1;' )
    with get_db_session() as session:
        try:
            current_over = pd.read_sql_query(query, session.bind, params={"commentary_id": commentary_id, "team_id":team_id})
            if current_over.empty:
                return 0,0
            balls=overs_to_balls(float(current_over["wrOverCount"].iloc[0]),match_type_id)
            team_wicket=int(current_over["wrTeamWicket"].iloc[0])  if current_over["wrTeamWicket"].iloc[0] is not None else 0
                
            return int(balls),team_wicket
            
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")
            return None  
def ordinal_suffix(n):
    if 11 <= n % 100 <= 13:  
        return "th"
    if n % 10 == 1:
        return "st"
    if n % 10 == 2:
        return "nd"
    if n % 10 == 3:
        return "rd"
    return "th"

def round_down(value):
    return math.floor(value * 10) / 10

def custom_round(number):
    if number - math.floor(number) == 0.5:
        return math.ceil(number)
    return round(number)

def reset_global_data(commentary_id,match_type_id):
    global  LD_OVERSESSION_MARKETS, LD_DEFAULT_VALUES,LD_FOW_MARKETS, LD_MARKET_TEMPLATE, LD_INNINGSSCORE_MARKETS,LD_LASTDIGIT_MARKETS, LD_ODDEVEN_MARKETS, LD_CARDS_RECEIVED

    for global_dict in [
        LD_OVERSESSION_MARKETS,
        LD_DEFAULT_VALUES,
        LD_MARKET_TEMPLATE,
        LD_FOW_MARKETS,
        LD_INNINGSSCORE_MARKETS,
        LD_LASTDIGIT_MARKETS,
        LD_ODDEVEN_MARKETS,
        LD_CARDS_RECEIVED
    ]:
        keys_to_delete = [key for key in global_dict.keys() if key.startswith(f"{commentary_id}")]
        
        # Remove the keys
        for key in keys_to_delete:
            del global_dict[key]

def deck():
    a = ['A','A','A','A','A','A','A','A','A','A','A','A',
        '2','2','2','2','2','2','2',
        '3','3','3','3',
        '4','4','4','4','4','4',
        '6','6','6','6',
        '10','10','10','10','10','10','10','10','10','10','10',
        'J','J','J','J',
        'K','K','K','K']
    return a


def create_deck(df):
    deck_list = []
    for index, row in df.iterrows():
        card = row["wrKey"]
        count = int(row["wrCount"])  
        deck_list.extend([card] * count)
    return deck_list


def get_set_deck(commentary_id,commentary_team):
    global LD_DECK
    query = text('SELECT * FROM "tblCommentaryCards" WHERE "wrCommentaryId"=:commentary_id ')
    
    with get_db_session() as session:
        try:
            result = pd.read_sql_query(query, session.bind, params={"commentary_id": commentary_id})
            if not result.empty:
                LD_DECK[f"{commentary_id}_{commentary_team}"]=create_deck(result)
                LD_FULLDECK[f"{commentary_id}_{commentary_team}"]=LD_DECK[f"{commentary_id}_{commentary_team}"]
            
        except SQLAlchemyError as e:
            print(f"Database query failed: {e}")

def find_fifty_percent(dictin, num_simulation):
    aa = list(dictin.keys())
    sum_freq = min(sum(dictin.values()),num_simulation)
    aa.sort()
    if sum(dictin.values()) == 0:
        return 0
    frq = 0
    sc_list = []
    frq_list = []
    diff_list = []
    for i in aa:
        frq += dictin[i]
        sc_list.append(i)
        frq_list.append(frq)
        diff_list.append(abs(0.5-round(frq/sum_freq,2)))
    middle_sc = sc_list[diff_list.index(min(diff_list))]
        
    return middle_sc


def keep_columns(df):
    columns_to_keep = [ "wrID", "wrCommentaryId", "wrEventRefID", "wrTeamID", "wrInningsID", "wrMarketName", "wrMargin", "wrStatus", "wrIsPredefineMarket", "wrIsOver", "wrOver", "wrIsPlayer", "wrPlayerID", "wrIsAutoCancel", "wrAutoOpenType", "wrAutoOpen", "wrAutoCloseType", "wrBeforeAutoClose", "wrAutoSuspendType", "wrBeforeAutoSuspend", "wrIsBallStart", "wrIsAutoResultSet", "wrAutoResultType", "wrAutoResultafterBall", "wrAfterWicketAutoSuspend", "wrAfterWicketNotCreated", "wrIsActive", "wrIsAllow", "wrCloseTime", "wrOpenTime", "wrSettledTime", "wrResult", "wrIsResult", "wrData", "wrLastUpdate", "wrIsSendData", "wrActionType", "wrMarketTemplateId", "wrMarketTypeId", "wrMarketTypeCategoryId", "wrCreateRefId", "wrOpenRefId", "wrCreateType", "wrCreate", "wrTemplateType", "wrDelay", "wrLineRatio", "wrOpenOdds", "wrMinOdds", "wrMaxOdds", "wrRateSource", "wrRateSourceRefID", "wrPredefinedValue", "wrLineType", "wrDefaultBackSize", "wrDefaultLaySize", "wrDefaultIsSendData", "wrRateDiff", "wrWicketNo", "wrCreatedBy", "wrIsInningRun", "wrAutoSuspendAfterChase", "wrAutoNotCreateAfterChase", "wrIsDefaultSetResult" ]
    existing_cols = [col for col in columns_to_keep if col in df.columns]
    
    return df[existing_cols].copy()


def keep_runner_columns(df):
    columns_to_keep = [ "wrRunnerId", "wrEventMarketId", "wrRunner", "wrLine", "wrOverRate", "wrUnderRate", "wrLastUpdate", "wrSelectionId", "wrSelectionStatus", "wrOrder", "wrLineRatio", "wrBackPrice", "wrBackSize", "wrLayPrice", "wrLaySize", "wrTeamId" ]
    existing_cols = [col for col in columns_to_keep if col in df.columns]
    
    return df[existing_cols].copy()