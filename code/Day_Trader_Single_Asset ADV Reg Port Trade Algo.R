helpeR::load_custom_functions()

all_aud_symbols <- get_oanda_symbols() %>%
  keep(~ str_detect(.x, "AUD")|str_detect(.x, "USD_SEK|USD_NOK|USD_HUF|USD_ZAR|USD_CNY|USD_MXN|USD_CNH|USD_CZK"))
asset_infor <- get_instrument_info()
aud_assets <- read_all_asset_data_intra_day(
  asset_list_oanda = all_aud_symbols,
  save_path_oanda_assets = "C:/Users/nikhi/Documents/Asset Data/oanda_data/",
  read_csv_or_API = "API",
  time_frame = "D",
  bid_or_ask = "bid",
  how_far_back = 12,
  start_date = (today() - days(4)) %>% as.character()
)
aud_assets <- aud_assets %>% map_dfr(bind_rows)
aud_usd_today <- get_aud_conversion(asset_data_daily_raw = aud_assets)

currency_conversion <-
  aud_usd_today %>%
  mutate(
    not_aud_asset = ending_value
  ) %>%
  dplyr::select(not_aud_asset, adjusted_conversion) %>%
  bind_rows(
    tibble(not_aud_asset = "AUD", adjusted_conversion = 1)
  )

asset_list_oanda =
  c("XAG_USD", "XAG_EUR", "XAG_CAD", "XAG_AUD", "XAG_GBP", "XAG_JPY", "XAG_SGD", "XAG_CHF",
    "XAG_NZD",
    "XAU_USD", "XAU_EUR", "XAU_CAD", "XAU_AUD", "XAU_GBP", "XAU_JPY", "XAU_SGD", "XAU_CHF",
    "XAU_NZD",
    "BTC_USD", "LTC_USD", "BCH_USD",
    "US30_USD", "FR40_EUR", "US2000_USD", "CH20_CHF", "SPX500_USD", "AU200_AUD",
    "JP225_USD", "JP225Y_JPY", "SG30_SGD", "EU50_EUR", "HK33_HKD","UK100_GBP",
    "AUD_USD", "EUR_USD", "GBP_USD", "USD_CHF", "USD_JPY", "USD_MXN", "USD_SEK", "USD_NOK",
    "NZD_USD", "USD_CAD", "USD_SGD", "ETH_USD", "XPT_USD", "XPD_USD",
    "USD_JPY", "GBP_JPY", "USD_SGD", "EUR_SEK",
    "DE30_EUR",
    "USD_CHF", "USD_SEK", "XCU_USD", "SUGAR_USD",
    "USD_MXN", "GBP_USD", "WTICO_USD", "EUR_JPY", "USD_NOK",
    "XAU_USD",
    "USD_CZK",  "WHEAT_USD",
    "EUR_USD", "SG30_SGD", "AU200_AUD", "XAG_USD",
    "EUR_GBP", "USD_CNH", "USD_CAD", "NAS100_USD",
    "EU50_EUR", "NATGAS_USD", "SOYBN_USD",
    "US2000_USD",
    "BCO_USD", "AUD_USD", "NZD_USD", "NZD_CHF", "WHEAT_USD",
    "JP225_USD", "SPX500_USD",
    "HK33_HKD", "USD_JPY",
    "BTC_USD",
    "AUD_NZD", "GBP_CHF",
    "EUR_HUF", "EUR_ZAR", "NZD_JPY", "EUR_NZD",
    "XAU_CAD", "GBP_JPY", "EUR_NOK", "USD_SGD", "EUR_SEK",
    "DE30_EUR",
    "AUD_CAD", "NZD_USD", "ETH_USD","BCO_USD", "AUD_USD",
    "XPD_USD",
    "UK100_GBP",
    "USD_CHF", "GBP_NZD",
    "GBP_SGD", "USD_SEK", "EUR_SGD", "XCU_USD", "SUGAR_USD", "CHF_ZAR",
    "AUD_CHF", "EUR_CHF", "USD_MXN", "GBP_USD", "WTICO_USD", "EUR_JPY", "USD_NOK",
    "XAU_USD",
    "USD_CZK", "AUD_SGD", "USD_HUF", "WHEAT_USD",
    "EUR_USD", "SG30_SGD", "GBP_AUD", "NZD_CAD", "AU200_AUD", "XAG_USD",
    "XAU_EUR", "EUR_GBP", "USD_CNH", "USD_CAD", "NAS100_USD",
    "EU50_EUR", "NATGAS_USD", "CAD_JPY", "FR40_EUR", "USD_ZAR", "XAU_GBP",
    "CH20_CHF", "ESPIX_EUR",
    "XPT_USD",
    "EUR_AUD", "SOYBN_USD",
    "US2000_USD",
    "XAG_USD", "XAG_EUR", "XAG_CAD", "XAG_AUD", "XAG_GBP", "XAG_JPY", "XAG_SGD", "XAG_CHF",
    "XAG_NZD",
    "XAU_USD", "XAU_EUR", "XAU_CAD", "XAU_AUD", "XAU_GBP", "XAU_JPY", "XAU_SGD", "XAU_CHF",
    "XAU_NZD",
    "BTC_USD", "LTC_USD", "BCH_USD",
    "US30_USD", "FR40_EUR", "US2000_USD", "CH20_CHF", "SPX500_USD", "AU200_AUD",
    "JP225_USD", "JP225Y_JPY", "SG30_SGD", "EU50_EUR", "HK33_HKD",
    "UK100_GBP",
    "GBP_CAD",
    "AUD_CAD",
    "AUD_USD",
    "AUD_JPY",
    "AUD_USD",
    "XCU_USD",
    "XAG_USD",
    "USD_JPY",
    "BTC_USD",
    "GBP_CAD"
  ) %>%
  unique()

asset_infor <- get_instrument_info()
raw_macro_data <- get_macro_event_data()
#---------------------Data
load_custom_functions()
db_location = "C:/Users/nikhi/Documents/Asset Data/Oanda_Asset_Data_Most_Assets_2025-09-13.db"
start_date_global = "2022-01-01"
end_date = today() %>% as.character()

Indices_Metals_Bonds <- list()

assets_to_algo =
  c(
    "GBP_NZD",
    "GBP_AUD",
    "GBP_USD",
    "GBP_CHF",

    "USD_CHF",
    "USD_JPY",
    "USD_CAD",
    "SPX500_USD",

    "JP225_USD",
    "HK33_HKD",
    "AU200_AUD",

    "XAG_USD",
    "XAG_EUR",
    "XAG_CAD",
    'XAG_GBP'
       ) %>% unique()

Indices_Metals_Bonds[[1]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = start_date_global,
    end_date = as.character(today() + days(30)),
    time_frame = "H1",
    bid_or_ask = "ask",
    assets = assets_to_algo
  ) %>%
  distinct()
Indices_Metals_Bonds[[2]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = start_date_global,
    end_date = as.character(today() + days(30)),
    time_frame = "H1",
    bid_or_ask = "bid",
    assets = assets_to_algo
  ) %>%
  distinct()

gc()
rm(missing_assets, db_location)
gc()

mean_values_by_asset_for_loop_H1_ask_algo <-
  wrangle_asset_data(
    asset_data_daily_raw = Indices_Metals_Bonds[[1]],
    summarise_means = TRUE
  )

rm(Indices_Metals_Bonds)
gc()

#-------------Indicator Inputs

end_time <- glue::glue("{floor_date(now(), 'week')} 07:59:00 AEST") %>% as_datetime(tz = "Australia/Canberra") + days(6)
current_time <- now()


margain_threshold <- 0.01
long_account_num <- 1
account_number_long <- "001-011-1615559-001"
account_name_long <- "primary"

short_account_num <- 3
account_number_short <- "001-011-1615559-004"
account_name_short <- "corr_no_macro"

long_account_num_equity <- 4
account_number_long_equity <- "001-011-1615559-002"
account_name_long_equity <- "equity_long"

short_account_num_equity <- 5
account_number_short_equity <- "001-011-1615559-005"
account_name_short_equity <- "equity_short"

trade_tracker_DB_path <-
  "C:/Users/nikhi/Documents//trade_data/trade_tracker_daily_buy_close endpoints.db"
trade_tracker_DB <- connect_db(trade_tracker_DB_path)

db_location = "C:/Users/nikhi/Documents/Asset Data/Oanda_Asset_Data_Most_Assets_2025-09-13.db"
end_date_day = today() %>% as.character()

rm(Indices_Metals_Bonds)
rm(starting_asset_data_ask_H1)
trades_opened <- 0
trades_closed <- 0
# risk_dollar_value = 10

gc()
load_custom_functions()
gc()

assets_to_use_algo <- assets_to_algo

trade_statement_GBP_ONLY <-
  "(pnorm_1000 > 0.83 & Asset == 'GBP_USD')|
   (pnorm_1000_roll_1000 > 0.77 & Asset == 'GBP_CHF')|
   (pnorm_error_200_rate_100 > 0.99 & Asset == 'GBP_USD')|
   (pnorm_error_20_rate_500 > 0.97 & Asset == 'GBP_CHF')|
   (pnorm_250_roll_250 > 0.71 & Asset == 'GBP_NZD')|
   (pnorm_1000_roll_1000 > 0.75 & Asset == 'GBP_AUD')|
   (pnorm_1000 > 0.83 & Asset == 'GBP_USD')|
   (pnorm_error_200_rate_100 > 0.99 & Asset == 'GBP_USD')"

trade_statement_XAG <-
  "
  (pnorm_250_port_perc10 > 0.99 & Asset == 'XAG_CAD')|
  (pnorm_250_port_roll_250 > 0.95 & Asset == 'XAG_CAD')|
  (pnorm_250_port_perc10 > 0.99 & Asset == 'XAG_EUR')|
  (pnorm_250_port_roll_250 > 0.95 & Asset == 'XAG_EUR')|
  (pnorm_250_port_roll_250 > 0.95 & Asset == 'XAG_GBP')

"

trade_statement_USD <-
  "
  (pnorm_250 > 0.87 & Asset == 'USD_CAD')|
  (pnorm_250_perc25 > 0.85 & Asset == 'SPX500_USD')|
  (pnorm_100 > 0.87 & Asset == 'SPX500_USD')|
  (pnorm_1000 > 0.85 & Asset == 'SPX500_USD')|
  (pnorm_250_roll_250_perc25 > 0.75 & Asset == 'SPX500_USD')|
  (pnorm_1000_perc25 > 0.83 & Asset == 'SPX500_USD')|
  (pnorm_100 > 0.85 & Asset == 'USD_CAD')|
  (pnorm_error_5_rate_500 > 0.99 & Asset == 'USD_JPY')|
  (pnorm_error_20_rate_500 > 0.99 & Asset == 'USD_JPY')|
  (pnorm_250_roll_250_perc10 > 0.77 & Asset == 'USD_JPY')|
  (pnorm_1000_roll_1000 > 0.81 & Asset == 'USD_CAD')|
  (pnorm_250_roll_250_perc10 > 0.77 & Asset == 'USD_CAD')|
  (rolling_error_var_pnorm_20_20 > 0.99 & Asset == 'USD_JPY')|
  (pnorm_1000_roll_1000 > 0.75 & Asset == 'USD_JPY')|
  (pnorm_1000_roll_1000_perc25 > 0.79 & Asset == 'USD_CAD')
"

safely_upload_to_db <- safely(update_local_db_file, otherwise = "error")
run_trades = TRUE
rm(start_date)

while (current_time < end_time) {

  current_time <- now() %>% as_datetime()
  current_minute <- lubridate::minute(current_time)
  current_hour <- lubridate::hour(current_time)
  current_date <- now() %>% as_date(tz = "Australia/Canberra")

  #----------------------Refresh Data Stores and LM model
  if(current_minute > 0 &
     current_minute < 5 &
     trades_opened == 0 &
     run_trades == TRUE &
     now(tzone = "Australia/Canberra") >= as_datetime("2026-12-07 09:00:00", tz = "Australia/Canberra")
     # ( (current_hour) == 0)
  ) {

    gc()
    Sys.sleep(2)
    gc()

    #-------------------------------------Update Data
    trades_opened <- 1
    how_far_back_date <- seq(today() - days(40), today(), by =  "days" ) %>%
      keep(
        ~ wday(.x) == 3
      ) %>%
      unlist() %>%
      as_date() %>%
      min()

    how_far_back_var <-
      as.numeric(today() - how_far_back_date)

    u1 <- "pass"

    u2 <- safely_upload_to_db(
      db_location = db_location,
      time_frame = "H1",
      bid_or_ask = "ask",
      asset_list_oanda = asset_list_oanda,
      how_far_back = how_far_back_var,
      take_last_value = TRUE
    )%>%
      pluck('result')

    u3 <- "pass"

    u4 <- safely_upload_to_db(
      db_location = db_location,
      time_frame = "H1",
      bid_or_ask = "bid",
      asset_list_oanda = asset_list_oanda,
      how_far_back = how_far_back_var,
      take_last_value = TRUE
    )%>%
      pluck('result')

    if(u2 == "error") {
      Sys.sleep(30)
      u2 <- safely_upload_to_db(
        db_location = db_location,
        time_frame = "H1",
        bid_or_ask = "ask",
        asset_list_oanda = asset_list_oanda,
        how_far_back = how_far_back_var
      )%>%
        pluck('result')
    }

    if(u4 == "error") {
      Sys.sleep(30)
      u4 <- safely_upload_to_db(
        db_location = db_location,
        time_frame = "H1",
        bid_or_ask = "bid",
        asset_list_oanda = asset_list_oanda,
        how_far_back = how_far_back_var
      )%>%
        pluck('result')
    }

    if(u1 != "error" & u2 != "error" & u3 != "error" & u4 != "error") {
      #-----------Single Asset Model
      if(
        run_trades == TRUE
        # current_hour != 0
      ) {

        rm(how_far_back_date, how_far_back_var, Indices_Metals_Bonds)

        tictoc::tic()
        single_asset_model_trades_GBP_ONLY <-
          portfolio_multimodel_New_algo_variant(
            assets_to_port =
              c(
                "GBP_NZD",
                "GBP_AUD",
                "GBP_USD",
                "GBP_CHF"
              ) %>% unique(),
            stop_factor_var = 10,
            currency_conversion = currency_conversion,
            asset_infor = asset_infor,
            db_location = db_location,
            start_date = as.character(today() - months(12)),
            profit_factor_var = 50,
            risk_dollar_value_var = 5,
            end_period = 132,
            trade_direction = "Long",
            end_point_loss = -5,
            end_point_profit = 25,
            regression_length = 25000,
            direct_return_cols = 24,
            lag_value_error = 132 + 1,
            low_to_price_lengths = c(400),
            cor_period = c(50),
            dependant_var = "Final_Return",
            save_location = "C:/Users/nikhi/Documents/trade_data/Day_Trader_Non_V3_Random_Models/",
            file_name_base_line = "GBP_MULTI_MODEL_",
            training_date = "2022-02-01",
            testing_date = as.character(today() - months(12)),
            xtnd_ss_cols_PR_cols = c(1,5,10,20,30,40,50,60,70,80,100,120) %>% unique(),
            xtnd_ss_cols_BR_periods = c(100,150,200,250,300,350,400,450, 50, 25, 500) %>% unique(),
            lag_dependant = 132 + 1,
            auto_cor_cols = 40,
            cor_skip_periods = c(1,2,4,5,6,8,10,12,14,16) %>% unique(),
            periods_to_use_deviation = c(1,10,20,30,40,50,100) %>% unique(),
            mean_periods_deviation = c(50, 100,150,200) %>% unique(),
            reg_iterations = 100,
            end_date = NULL,


            estimate_trades = TRUE,
            trade_statement = trade_statement_GBP_ONLY,
            current_time = current_time
          )

        message(dim(single_asset_model_trades_GBP_ONLY)[1])

        single_asset_model_trades_XAG <-
          portfolio_multimodel_New_algo_variant(
            assets_to_port =
              c(
                "XAG_USD",
                "XAG_EUR",
                "XAG_CAD",
                'XAG_GBP'
              ) %>% unique(),
            stop_factor_var = 10,
            currency_conversion = currency_conversion,
            asset_infor = asset_infor,
            db_location = db_location,
            start_date = as.character(today() - months(12)),
            profit_factor_var = 100,
            risk_dollar_value_var = 5,
            end_period = 132,
            trade_direction = "Long",
            end_point_loss = -5,
            end_point_profit = 100,
            regression_length = 25000,
            direct_return_cols = 24,
            lag_value_error = 132 + 1,
            low_to_price_lengths = c(400),
            cor_period = c(50),
            dependant_var = "Final_Return",
            save_location = "C:/Users/nikhi/Documents/trade_data/Day_Trader_Non_V3_Random_Models/",
            file_name_base_line = "XAG_MULTI_MODEL_",
            # training_date = "2022-02-01",
            training_date = "2021-02-01",
            # testing_date = "2023-11-01",
            testing_date = as.character(today() - months(12)),
            xtnd_ss_cols_PR_cols = c(1,5,10,15,20,25,30,35,40,45,50,55,60,70,80,100,120) %>% unique(),
            xtnd_ss_cols_BR_periods = c(100,150,200,250,300,350,400,450, 50, 25, 500) %>% unique(),
            lag_dependant = 132 + 1,
            auto_cor_cols = 10,
            cor_skip_periods = c(1,2,4,5) %>% unique(),
            periods_to_use_deviation = c(1,10,20,30,40,50,100,120) %>% unique(),
            mean_periods_deviation = c(50, 100,150,200,250,300,500) %>% unique(),
            reg_iterations = 100,
            end_date = NULL,

            estimate_trades = TRUE,
            trade_statement = trade_statement_XAG,
            current_time = current_time
          )


        single_asset_model_trades_USD <-
          portfolio_multimodel_New_algo_variant(
            assets_to_port =
              c(
                "USD_CHF",
                "USD_JPY",
                "USD_CAD",
                "SPX500_USD"
              ) %>% unique(),
            stop_factor_var = 15,
            currency_conversion = currency_conversion,
            asset_infor = asset_infor,
            db_location = db_location,
            start_date = as.character(today() - months(12)),
            profit_factor_var = 60,
            risk_dollar_value_var = 5,
            end_period = 132,
            trade_direction = "Long",
            end_point_loss = -5,
            end_point_profit = 20,
            regression_length = 25000,
            direct_return_cols = 24,
            lag_value_error = 132 + 1,
            low_to_price_lengths = c(400),
            cor_period = c(50),
            dependant_var = "Final_Return",
            save_location = "C:/Users/nikhi/Documents/trade_data/Day_Trader_Non_V3_Random_Models/",
            file_name_base_line = "USD_MULTI_MODEL_",
            training_date = "2021-02-01",
            testing_date = as.character(today() - months(12)),
            xtnd_ss_cols_PR_cols = c(1,5,10,20,30,40,50,60,70,80,100,120) %>% unique(),
            xtnd_ss_cols_BR_periods = c(100,150,200,250,300,350,400,450, 50, 25, 500) %>% unique(),
            lag_dependant = 132 + 1,
            auto_cor_cols = 40,
            cor_skip_periods = c(1,2,4,5,6,8,10,12,14,16) %>% unique(),
            periods_to_use_deviation = c(1,10,20,30,40,50,100) %>% unique(),
            mean_periods_deviation = c(50, 100,150,200) %>% unique(),
            reg_iterations = 100,
            end_date = NULL,

            estimate_trades = TRUE,
            trade_statement = trade_statement_USD,
            current_time = current_time
          )

        single_asset_model_trades_filt <-
          single_asset_model_trades_GBP_ONLY %>%
          bind_rows(single_asset_model_trades_XAG) %>%
          bind_rows(single_asset_model_trades_USD)

        tictoc::toc()

        message(dim(single_asset_model_trades_filt)[1])

      } else {

        single_asset_model_trades_filt <-
          tibble(xx = "a") %>%
          filter(xx == "b")

      }

      if(dim(single_asset_model_trades_filt)[1] > 0) {
        single_asset_model_trades_filt <-
          single_asset_model_trades_filt%>%
          mutate(kk = row_number()) %>%
          split(.$kk) %>%
          map_dfr(
            ~
              get_stops_profs_volume_trades(
                tagged_trades = .x,
                mean_values_by_asset = mean_values_by_asset_for_loop_H1_ask_algo,
                trade_col = "trade_col",
                currency_conversion = currency_conversion,
                risk_dollar_value = .x$risk_dollar_value[1] %>% as.numeric(),
                stop_factor = .x$stop_factor[1] %>% as.numeric(),
                profit_factor = .x$profit_factor[1] %>% as.numeric(),
                asset_col = "Asset",
                stop_col = "stop_value",
                profit_col = "profit_value",
                price_col = "Price",
                trade_return_col = "trade_returns"
              )
          ) %>%
          mutate(
            periods_ahead = as.character(periods_ahead),
            end_point_loss = as.character(end_point_loss),
            end_point_profit = as.character(end_point_profit)
          ) %>%
          ungroup() %>%
          distinct()

      } else {
        single_asset_model_trades_filt <- NULL
      }

      #-------------------------All Trades
      total_trades <-
        list(single_asset_model_trades_filt) %>%
        map_dfr(bind_rows)

      rm(
        # single_asset_model_trades_filt,
        total_trades_macro_only_port_stops,
        single_asset_model_trades,
        raw_macro_data,
        total_trades_macro_only_port)

      if(dim(total_trades)[1] > 0) {

        for (i in 1:dim(total_trades)[1]) {

          account_details_long <- get_account_summary(account_var = long_account_num)
          margain_available_long <- account_details_long$marginAvailable %>% as.numeric()
          margain_used_long <- account_details_long$marginUsed%>% as.numeric()
          total_margain_long <- margain_available_long + margain_used_long
          percentage_margain_available_long <- margain_available_long/total_margain_long

          account_details_short <- get_account_summary(account_var = short_account_num)
          margain_available_short <- account_details_short$marginAvailable %>% as.numeric()
          margain_used_short <- account_details_short$marginUsed%>% as.numeric()
          total_margain_short <- margain_available_short + margain_used_short
          percentage_margain_available_short <- margain_available_short/total_margain_short

          Sys.sleep(1)

          trade_direction <- total_trades$trade_col[i] %>% as.character()
          asset <- total_trades$Asset[i] %>% as.character()
          volume_trade <- total_trades$volume_required[i] %>% as.numeric()
          volume_trade <- ifelse(trade_direction == "Short" & volume_trade > 0, -1*volume_trade, volume_trade)
          volume_trade <- ifelse(trade_direction == "Long" & volume_trade < 0, -1*volume_trade, volume_trade)

          loss_var <- total_trades$stop_value[i] %>% as.numeric()
          profit_var <- total_trades$profit_value[i] %>% as.numeric()

          if(loss_var > 9) { loss_var <- round(loss_var)}
          if(profit_var > 9) { profit_var <- round(profit_var)}

          if(percentage_margain_available_long[1] > margain_threshold & trade_direction == "Long") {

            volume_trade <- ifelse(volume_trade < 0, -1*volume_trade, volume_trade)

            # This is misleading because it is price distance and not pip distance
            http_return <- oanda_place_order_pip_stop(
              asset = asset,
              volume = volume_trade,
              stopLoss = loss_var,
              takeProfit = profit_var,
              type = "MARKET",
              timeinForce = "FOK",
              acc_name = account_name_long,
              position_fill = "OPEN_ONLY" ,
              price
            )

            cleaned_trade_details <-
              extract_put_request_return(http_return) %>%
              mutate(Asset = asset,
                     trade_col = trade_direction,
                     account_var = long_account_num,
                     account_name = account_name_long,
                     status = "OPEN",
                     periods_ahead = total_trades$periods_ahead[i] %>% as.numeric(),
                     end_point_loss = total_trades$end_point_loss[i] %>% as.numeric(),
                     end_point_profit = total_trades$end_point_profit[i] %>% as.numeric()
              )

            append_table_sql_lite(.data = cleaned_trade_details,
                                  table_name = "trade_tracker_endpoints",
                                  conn = trade_tracker_DB)

          }

          if(percentage_margain_available_short[1] > margain_threshold & trade_direction == "Short") {

            volume_trade <- ifelse(volume_trade > 0, -1*volume_trade, volume_trade)

            # This is misleading because it is price distance and not pip distance
            http_return <- oanda_place_order_pip_stop(
              asset = asset,
              volume = volume_trade,
              stopLoss = loss_var,
              takeProfit = profit_var,
              type = "MARKET",
              timeinForce = "FOK",
              acc_name = account_name_short,
              position_fill = "OPEN_ONLY" ,
              price
            )

            cleaned_trade_details <-
              extract_put_request_return(http_return) %>%
              mutate(Asset = asset,
                     trade_col = trade_direction,
                     account_var = short_account_num,
                     account_name = account_name_short,
                     status = "OPEN",
                     periods_ahead = total_trades$periods_ahead[i] %>% as.numeric(),
                     end_point_loss = total_trades$end_point_loss[i] %>% as.numeric(),
                     end_point_profit = total_trades$end_point_profit[i] %>% as.numeric() )

            append_table_sql_lite(.data = cleaned_trade_details,
                                  table_name = "trade_tracker_endpoints",
                                  conn = trade_tracker_DB)

          }

        }

      }

    }

    if(u1 == "error" | u2 == "error" | u3 == "error" | u4 == "error") {
      gc()
      Sys.sleep(540)
    }

    gc()
    Sys.sleep(2)
    gc()
    trades_closed = 0
    trades_opened <- 0

  }

  if(
    now(tzone = "Australia/Canberra") < as_datetime("2026-12-07 06:00:00", tz = "Australia/Canberra")
  ){
    Sys.sleep(600)
  }

  if(trades_closed == 0 &
     now(tzone = "Australia/Canberra") >= as_datetime("2026-12-07 07:00:00", tz = "Australia/Canberra") ) {

    rm(positions_tagged_as_part_of_algo)

    trades_closed <- 1

    trades_from_DB <-
      DBI::dbGetQuery(conn = trade_tracker_DB,
                      statement = "SELECT * FROM trade_tracker_endpoints") %>%
      filter(
        Asset %in% assets_to_use_algo
      )

    if(dim(trades_from_DB)[1] > 0){

      account_Long_1_Ids <-
        trades_from_DB %>%
        filter(status == "OPEN") %>%
        filter(account_var == long_account_num) %>%
        dplyr::select(tradeID, Asset, periods_ahead, account_name, end_point_loss, end_point_profit)

      account_Long_2_Ids <-
        trades_from_DB %>%
        filter(status == "OPEN") %>%
        filter(account_var == long_account_num_equity) %>%
        dplyr::select(tradeID, Asset, periods_ahead, account_name, end_point_loss, end_point_profit)

      account_Short_1_Ids <-
        trades_from_DB %>%
        filter(status == "OPEN") %>%
        filter(account_var == short_account_num) %>%
        dplyr::select(tradeID, Asset, periods_ahead, account_name, end_point_loss, end_point_profit)

      account_Short_2_Ids <-
        trades_from_DB %>%
        filter(status == "OPEN") %>%
        filter(account_var == short_account_num_equity) %>%
        dplyr::select(tradeID, Asset, periods_ahead, account_name, end_point_loss, end_point_profit)

      open_positions_account_long1 <-
        get_Open_positions(account_var = long_account_num) %>%
        mutate(id = as.character(id)) %>%
        left_join(
          account_Long_1_Ids, by = c("id" = "tradeID", "Asset")
        ) %>%
        filter(!is.na(periods_ahead))

      # message(open_positions_account_long1)

      open_positions_account_long2 <-
        get_Open_positions(account_var = long_account_num_equity)  %>%
        mutate(id = as.character(id)) %>%
        left_join(
          account_Long_2_Ids, by = c("id" = "tradeID", "Asset")
        ) %>%
        filter(!is.na(periods_ahead))

      # message(open_positions_account_long2)

      open_positions_account_short1 <-
        get_Open_positions(account_var = short_account_num) %>%
        mutate(id = as.character(id)) %>%
        left_join(
          account_Short_1_Ids, by = c("id" = "tradeID", "Asset")
        ) %>%
        filter(!is.na(periods_ahead))

      # message(open_positions_account_short1)

      open_positions_account_short2 <-
        get_Open_positions(account_var = short_account_num_equity)  %>%
        mutate(id = as.character(id)) %>%
        left_join(
          account_Short_2_Ids, by = c("id" = "tradeID", "Asset")
        ) %>%
        filter(!is.na(periods_ahead))

      # message(open_positions_account_short2)

      positions_tagged_as_part_of_algo_raw <-
        open_positions_account_long1 %>%
        mutate(openTime = as_datetime(openTime, tz = "Australia/Canberra"),
               time_in_process =  abs(as.numeric(current_time - openTime, units = "hours")),
               flagged_for_close = time_in_process >= periods_ahead) %>%
        bind_rows(
          open_positions_account_long2 %>%
            mutate(openTime = as_datetime(openTime, tz = "Australia/Canberra"),
                   time_in_process =  abs(as.numeric(current_time - openTime, units = "hours")),
                   flagged_for_close = time_in_process >= periods_ahead)
        )%>%
        bind_rows(
          open_positions_account_short1 %>%
            mutate(openTime = as_datetime(openTime, tz = "Australia/Canberra"),
                   time_in_process =  abs(as.numeric(current_time - openTime, units = "hours")),
                   flagged_for_close = time_in_process >= periods_ahead)
        )%>%
        bind_rows(
          open_positions_account_short2 %>%
            mutate(openTime = as_datetime(openTime, tz = "Australia/Canberra"),
                   time_in_process =  abs(as.numeric(current_time - openTime, units = "hours")),
                   flagged_for_close = time_in_process >= periods_ahead)
        ) %>%
        mutate(time_in_process = as.numeric(time_in_process),
               unrealizedPL = as.numeric(unrealizedPL),
               unrealizedPL = as.numeric(unrealizedPL),
               end_point_profit = as.numeric(end_point_profit),
               end_point_loss = as.numeric(end_point_loss) ) %>%
        mutate(
          flagged_for_close =
            (time_in_process >= periods_ahead) | (unrealizedPL >= end_point_profit) |
            (unrealizedPL <= end_point_loss),
          how_far_from_profit = ( abs(unrealizedPL) - abs(end_point_profit) ),
          how_far_from_loss = ( abs(unrealizedPL) - abs(end_point_loss) )
        )

      positions_tagged_as_part_of_algo <-
        positions_tagged_as_part_of_algo_raw %>%
        filter(
          (time_in_process >= periods_ahead) | (unrealizedPL >= end_point_profit) |
            (unrealizedPL <= end_point_loss) | flagged_for_close == TRUE
        )


      if(dim(positions_tagged_as_part_of_algo)[1] > 0) {

        positions_tagged_as_part_of_algo <-
          positions_tagged_as_part_of_algo %>%
          mutate(
            market_open_times =
              case_when(
                Asset %in% c("CH20_CHF") &
                  lubridate::wday(today()) == 2 & current_hour < 18 ~ FALSE,
                Asset %in% c("UK100_GBP") &
                  lubridate::wday(today()) == 2 & current_hour <= 12 ~ FALSE,
                TRUE ~ TRUE
              )
          ) %>%
          filter(market_open_times == TRUE)

      }

      if(dim(positions_tagged_as_part_of_algo)[1] > 0) {

        for (i in 1:dim(positions_tagged_as_part_of_algo)[1] ) {

          account_name_for_close <-
            positions_tagged_as_part_of_algo$account_name[i] %>% as.character()
          account_num_for_close <-
            positions_tagged_as_part_of_algo$account_var[i] %>% as.character()
          id_for_close <-
            positions_tagged_as_part_of_algo$id[i] %>% as.character()
          units_for_close <-
            positions_tagged_as_part_of_algo$currentUnits[i] %>% as.numeric()

          returned_code <- oanda_close_trade_ID(
            tradeID = id_for_close,
            units = units_for_close,
            account = account_name_for_close
          )

          check_if_position_still_open <-
            get_Open_positions(account_var = account_num_for_close) %>%
            mutate(id = as.character(id)) %>%
            filter(id == id_for_close )

          Sys.sleep(1)

          if(dim(check_if_position_still_open)[1] > 0) {
            oanda_close_trade_ID(
              tradeID = id_for_close,
              units = units_for_close,
              account = account_name_for_close
            )
          }

          Sys.sleep(2)

        }

      }
    }


    Sys.sleep(5)

    rm(positions_tagged_as_part_of_algo, check_if_position_still_open)


  }


  if( current_minute >= 59 & current_minute <= 59 ) {
    trades_opened <- 0
    trades_closed <- 0
  }

  if( current_minute >= 58 & current_minute <= 59 ) {
    trades_closed <- 0
    trades_opened <- 0
  }

  if( current_minute >= 57 & current_minute <= 58 ) {
    trades_closed <- 0
    trades_opened <- 0
  }

  if( current_minute >= 56 & current_minute <= 57 ) {
    trades_closed <- 0
    trades_opened <- 0
  }

  if( current_minute >= 5 & current_minute <= 5 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 10 & current_minute <= 10 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 15 & current_minute <= 15 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 20 & current_minute <= 20 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 25 & current_minute <= 25 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 30 & current_minute <= 30 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 35 & current_minute <= 35 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 40 & current_minute <= 40 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 45 & current_minute <= 45 ) {
    trades_closed <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 55 & current_minute <= 55 ) {
    trades_closed <- 0
    trades_opened <- 0
    Sys.sleep(10)
  }

  if( current_minute >= 54 & current_minute <= 55 ) {
    trades_closed <- 0
    trades_opened <- 0
    Sys.sleep(10)
  }

}
