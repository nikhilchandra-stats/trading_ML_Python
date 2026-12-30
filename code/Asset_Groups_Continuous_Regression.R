helpeR::load_custom_functions()

all_aud_symbols <- get_oanda_symbols() %>%
  keep(~ str_detect(.x, "AUD")|str_detect(.x, "USD_SEK|USD_NOK|USD_HUF|USD_ZAR|USD_CNY|USD_MXN"))
asset_infor <- get_instrument_info()
aud_assets <- read_all_asset_data_intra_day(
  asset_list_oanda = all_aud_symbols,
  save_path_oanda_assets = "D:/trade_data//oanda_data/",
  read_csv_or_API = "API",
  time_frame = "D",
  bid_or_ask = "bid",
  how_far_back = 10,
  start_date = (today() - days(7)) %>% as.character()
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
  c("HK33_HKD", "USD_JPY",
    "BTC_USD",
    "AUD_NZD", "GBP_CHF",
    "EUR_HUF", "EUR_ZAR", "NZD_JPY", "EUR_NZD",
    "USB02Y_USD",
    "XAU_CAD", "GBP_JPY", "EUR_NOK", "USD_SGD", "EUR_SEK",
    "DE30_EUR",
    "AUD_CAD",
    "UK10YB_GBP",
    "XPD_USD",
    "UK100_GBP", "NZD_USD",
    "USD_CHF", "GBP_NZD",
    "GBP_SGD", "USD_SEK", "EUR_SGD", "XCU_USD", "SUGAR_USD", "CHF_ZAR",
    "AUD_CHF", "EUR_CHF", "USD_MXN", "GBP_USD", "WTICO_USD", "EUR_JPY", "USD_NOK",
    "XAU_USD",
    "DE10YB_EUR",
    "USD_CZK", "AUD_SGD", "USD_HUF", "WHEAT_USD",
    "EUR_USD", "SG30_SGD", "GBP_AUD", "NZD_CAD", "AU200_AUD", "XAG_USD",
    "XAU_EUR", "EUR_GBP", "USD_CNH", "USD_CAD", "NAS100_USD",
    "USB10Y_USD",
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
    "USB02Y_USD", "USB05Y_USD", "USB30Y_USD", "USB10Y_USD", "UK100_GBP") %>%
  unique()

asset_infor <- get_instrument_info()
raw_macro_data <- get_macro_event_data()
#---------------------Data
load_custom_functions()
db_location = "C:/Users/nikhi/Documents//Asset Data/Oanda_Asset_Data_Most_Assets_2025-09-13.db"
start_date = "2012-01-01"
training_end_date = "2016-01-01"
end_date = today() %>% as.character()
Indices_Metals_Bonds <- list()

assets_to_port =
  c(
    "JP225_USD",
    "NAS100_USD",
    "DE30_EUR",
    "USD_CAD",
    "USD_JPY",
    "USD_MXN",
    "USD_CHF",
    "XAU_USD",
    "XAU_EUR"
  ) %>% unique()

asset_group_1 <-
  c(
    "USD_CAD",
    "USD_JPY",
    "USD_MXN",
    "USD_CHF"
  )

asset_group_2 <-
  c(
    "JP225_USD",
    "NAS100_USD",
    "DE30_EUR"
  )

asset_group_3 <-
  c(
    "XAU_USD",
    "XAU_EUR"
  )

periods_wanted_vec = c(200,200,200)
risk_dollar_value_vec = c(5,5,5)
reg_sample_requirement = 4000
random_sample_hours = 3000
periods_ahead_return = 200
db_save_location = "C:/Users/nikhi/Documents//trade_data//Continuous_Regression_3_Asset.db"
redo_db = FALSE

for (j in 2:500) {

  start_date_random <-
    seq(as_date("2013-01-01"), as_date("2024-01-01"), "months") %>%
    sample(1)

  end_date_random <- start_date_random + months(16)

  Indices_Metals_Bonds[[1]] <-
    get_db_data_quickly_algo(
      db_location = db_location,
      start_date = start_date_random,
      end_date = end_date_random,
      time_frame = "H1",
      bid_or_ask = "ask",
      assets =   assets_to_port
    ) %>%
    distinct()
  Indices_Metals_Bonds[[2]] <-
    get_db_data_quickly_algo(
      db_location = db_location,
      start_date = start_date_random,
      end_date = end_date_random,
      time_frame = "H1",
      bid_or_ask = "bid",
      assets =   assets_to_port
    ) %>%
    distinct()

  dates_to_loop_through <-
    seq(as_datetime(start_date_random, tz = "Australia/Canberra") + hours(reg_sample_requirement),
        as_datetime(end_date_random, tz = "Australia/Canberra"),
        "hour")

  for ( i in 2:20 ) {

    max_required_start_date <-
      end_date_random - hours(random_sample_hours + 100)

    random_date_chosen_j_start <-
      dates_to_loop_through %>%
      keep(~ .x < max_required_start_date) %>%
      sample(1)

    random_date_chosen_j_end <- random_date_chosen_j_start + hours(random_sample_hours)

    resulting_training_date <- random_date_chosen_j_end - hours(periods_ahead_return + 100)

    Temporary_Data <-
      Indices_Metals_Bonds %>%
      map(
        ~ .x %>%
          filter(Date >= random_date_chosen_j_start & Date <= random_date_chosen_j_end)
      )

    gc()

    Temp_REsults <-
      dynamic_stop_prof_reg_price_based_fast(
      Indices_Metals_Bonds = Temporary_Data,
      currency_group_1 = asset_group_1,
      equity_group_2 = asset_group_2,
      commod_group_3 = asset_group_3,
      risk_dollar_value_vec = c(5,5,5),
      periods_wanted_vec = c(2,2,2),
      complete_param_list =
        list(
          list(
            c(3,3,3),
            c(6,6,6),
            c(100,100,100),
            c(500,500,500)
          ),
          list(
            c(2,2,2),
            c(6,6,6),
            c(100,100,100),
            c(500,500,500)
          ),
          list(
            c(3,3,3),
            c(7,7,7),
            c(50,50,50),
            c(250,250,250)
          ),
          list(
            c(5,5,5),
            c(9,9,9),
            c(150,150,150),
            c(600,600,600)
          )
        ),
      forced_independant_lag = 3,
      dependant_variable = "period_return_200_Price",
      Brownian_Periods = c(100,200,300,400,500),
      cor_period = c(100,200,300),
      indpndt_remove_first_X_rows = 800,
      training_date =  resulting_training_date,
      currency_conversion = currency_conversion,
      asset_infor = asset_infor
    ) %>%
      pluck("results_only")

    # check_training_date <- Temp_REsults$training_only$Date %>% max()
    # check_testing_start_date <- Temp_REsults$results_only$Date %>% min()
    # check_testing_start_date > check_training_date


    upload_values <-
      Temp_REsults %>%
      filter(Date >  resulting_training_date) %>%
      arrange(Date) %>%
      slice_head(n = 10)

    if(redo_db == TRUE & i == 1 & j == 1) {
      redo_db = FALSE
      db_save_location_con <- connect_db(db_save_location)
      write_table_sql_lite(conn = db_save_location_con,
                           .data = upload_values,
                           table_name = "Continuous_Regression_3_Asset")
      DBI::dbDisconnect(db_save_location_con)
      rm(db_save_location_con)
    } else {

      redo_db = FALSE
      db_save_location_con <- connect_db(db_save_location)
      append_table_sql_lite(conn = db_save_location_con,
                           .data = upload_values,
                           table_name = "Continuous_Regression_3_Asset")
      DBI::dbDisconnect(db_save_location_con)
      rm(db_save_location_con)

    }

    rm(Temp_REsults, Temporary_Data, resulting_training_date, random_date_chosen_j_end)

  }

}
