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
db_location = "C:/Users/Nikhil Chandra/Documents/Asset Data/Oanda_Asset_Data_Most_Assets_2025-09-13.db"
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

Indices_Metals_Bonds[[1]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = start_date,
    end_date = training_end_date,
    time_frame = "H1",
    bid_or_ask = "ask",
    assets =   assets_to_port
  ) %>%
  distinct()
Indices_Metals_Bonds[[2]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = start_date,
    end_date = training_end_date,
    time_frame = "H1",
    bid_or_ask = "bid",
    assets =   assets_to_port
  ) %>%
  distinct()

periods_wanted_vec = c(100,100,100)
risk_dollar_value_vec = c(5,5,5)
return_structure_db <- "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db"
overwrite_db = TRUE

for (i in 1:50) {

  volatility_factor_stop_vec = c(round(runif(1,2,10)),round(runif(1,2,10)),round(runif(1,2,10)))
  volatility_factor_profit_vec = volatility_factor_stop_vec*(runif(1,1,5))
  profit_multiple_vec = c(1,1,1)
  running_volatility_period_max_vec = c(round(runif(1,20,200)),round(runif(1,20,200)),round(runif(1,20,200)))
  running_volatility_period_mean_vec = c(round(runif(1,50,400)),round(runif(1,50,400)),round(runif(1,50,400)))


  temporary_data <-
    get_3Group_Return_Structure(
      Indices_Metals_Bonds = Indices_Metals_Bonds,
      asset_group_1 = asset_group_1,
      asset_group_2 = asset_group_2,
      asset_group_3 = asset_group_3,
      periods_wanted_vec =periods_wanted_vec,
      risk_dollar_value_vec = risk_dollar_value_vec,
      volatility_factor_stop_vec = volatility_factor_stop_vec,
      volatility_factor_profit_vec = volatility_factor_profit_vec,
      profit_multiple_vec = profit_multiple_vec,
      running_volatility_period_max_vec = running_volatility_period_max_vec,
      running_volatility_period_mean_vec = running_volatility_period_mean_vec,
      currency_conversion = currency_conversion,
      asset_infor = asset_infor
    )

  db_con <- connect_db(return_structure_db)
  if(i == 1 & overwrite_db == TRUE) {
    write_table_sql_lite(.data = temporary_data$all_returns_summary %>% mutate(sim_id = runif(n = 1, min = 0, max = 100000) ),
                         table_name = "Asset_Return_Structure_Sim",
                         conn = db_con,
                         overwrite_true = TRUE)
  } else {
    append_table_sql_lite(.data = temporary_data$all_returns_summary %>% mutate(sim_id = runif(n = 1, min = 0, max = 100000) ),
                         table_name = "Asset_Return_Structure_Sim",
                         conn = db_con)
  }

}



get_3Group_Return_Structure <-
  function(
    Indices_Metals_Bonds = Indices_Metals_Bonds,
    asset_group_1 = asset_group_1,
    asset_group_2 = asset_group_2,
    asset_group_3,
    periods_wanted_vec = c(100,100,100),
    risk_dollar_value_vec = c(5,5,5),
    volatility_factor_stop_vec = c(2,2,2),
    volatility_factor_profit_vec = c(4,4,4),
    profit_multiple_vec = c(2,2,2),
    running_volatility_period_max_vec = c(100,100,100),
    running_volatility_period_mean_vec = c(100,100,100),
    currency_conversion = currency_conversion,
    asset_infor = asset_infor
    ) {

    simulation_structure <-
      tibble(
        asset_groups =
          c(
            asset_group_1 %>% paste(collapse = ","),
            asset_group_2 %>% paste(collapse = ","),
            asset_group_3 %>% paste(collapse = ",")
          ),
        periods_wanted = periods_wanted_vec,
        risk_dollar_value = risk_dollar_value_vec,
        volatility_factor_stop = volatility_factor_stop_vec,
        volatility_factor_profit = volatility_factor_profit_vec,
        profit_multiple = profit_multiple_vec,
        running_volatility_period_max = running_volatility_period_max_vec,
        running_volatility_period_mean = running_volatility_period_mean_vec
      )

    Returns_Group_1 <-
      get_dynamic_stop_prof_returns(
        Ask_Data = Indices_Metals_Bonds[[1]] %>% filter( str_detect(as.character(simulation_structure$asset_groups[1]), Asset ) == TRUE ),
        Bid_Data = Indices_Metals_Bonds[[2]] %>% filter( str_detect(as.character(simulation_structure$asset_groups[1]), Asset ) == TRUE ),
        periods_wanted = simulation_structure$periods_wanted[1],
        trade_direction = "Long",
        currency_conversion =currency_conversion,
        asset_infor = asset_infor,
        slippage_percent = 0,
        risk_dollar_value = simulation_structure$risk_dollar_value[1],
        volatility_factor_stop = simulation_structure$volatility_factor_stop[1],
        volatility_factor_profit = simulation_structure$volatility_factor_profit[1],
        profit_multiple = simulation_structure$profit_multiple[1],
        running_volatility_period_max = simulation_structure$running_volatility_period_max[1],
        running_volatility_period_mean = simulation_structure$running_volatility_period_mean[1]
      )

    Returns_Group_1_summary <-
      Returns_Group_1 %>%
      group_by(
        Date,
        volatility_factor_stop,
        volatility_factor_profit,
        profit_multiple,
        running_volatility_period_max ,
        running_volatility_period_mean
      ) %>%
      summarise(
        across(contains("period_return_"),
               .fns = ~ sum(., na.rm = T))
      )

    Returns_Group_2 <-
      get_dynamic_stop_prof_returns(
        Ask_Data = Indices_Metals_Bonds[[1]] %>% filter( str_detect(as.character(simulation_structure$asset_groups[2]), Asset ) == TRUE ),
        Bid_Data = Indices_Metals_Bonds[[2]] %>% filter( str_detect(as.character(simulation_structure$asset_groups[2]), Asset ) == TRUE ),
        periods_wanted = simulation_structure$periods_wanted[2],
        trade_direction = "Long",
        currency_conversion =currency_conversion,
        asset_infor = asset_infor,
        slippage_percent = 0,
        risk_dollar_value = simulation_structure$risk_dollar_value[2],
        volatility_factor_stop = simulation_structure$volatility_factor_stop[2],
        volatility_factor_profit = simulation_structure$volatility_factor_profit[2],
        profit_multiple = simulation_structure$profit_multiple[2],
        running_volatility_period_max = simulation_structure$running_volatility_period_max[2],
        running_volatility_period_mean = simulation_structure$running_volatility_period_mean[2]
      )

    Returns_Group_2_summary <-
      Returns_Group_2 %>%
      group_by(
        Date,
        volatility_factor_stop,
        volatility_factor_profit,
        profit_multiple,
        running_volatility_period_max ,
        running_volatility_period_mean
      ) %>%
      summarise(
        across(contains("period_return_"),
               .fns = ~ sum(., na.rm = T))
      )

    Returns_Group_3 <-
      get_dynamic_stop_prof_returns(
        Ask_Data = Indices_Metals_Bonds[[1]] %>% filter( str_detect(as.character(simulation_structure$asset_groups[3]), Asset ) == TRUE ),
        Bid_Data = Indices_Metals_Bonds[[2]] %>% filter( str_detect(as.character(simulation_structure$asset_groups[3]), Asset ) == TRUE ),
        periods_wanted = simulation_structure$periods_wanted[3],
        trade_direction = "Long",
        currency_conversion =currency_conversion,
        asset_infor = asset_infor,
        slippage_percent = 0,
        risk_dollar_value = simulation_structure$risk_dollar_value[3],
        volatility_factor_stop = simulation_structure$volatility_factor_stop[3],
        volatility_factor_profit = simulation_structure$volatility_factor_profit[3],
        profit_multiple = simulation_structure$profit_multiple[3],
        running_volatility_period_max = simulation_structure$running_volatility_period_max[3],
        running_volatility_period_mean = simulation_structure$running_volatility_period_mean[3]
      )

    Returns_Group_3_summary <-
      Returns_Group_3 %>%
      group_by(
        Date,
        volatility_factor_stop,
        volatility_factor_profit,
        profit_multiple,
        running_volatility_period_max ,
        running_volatility_period_mean
      ) %>%
      summarise(
        across(contains("period_return_"),
               .fns = ~ sum(., na.rm = T))
      )

    all_returns_summary <-
      Returns_Group_1_summary %>%
      ungroup() %>%
      mutate(
        Group = as.character(simulation_structure$asset_groups[1])
      ) %>%
      bind_rows(Returns_Group_2_summary %>%
                  ungroup() %>%
                  mutate(
                    Group = as.character(simulation_structure$asset_groups[2])
                  )
      )%>%
      bind_rows(Returns_Group_3_summary %>%
                  ungroup() %>%
                  mutate(
                    Group = as.character(simulation_structure$asset_groups[3])
                  )
      )

    all_returns_summary_total <-
      all_returns_summary %>%
      ungroup() %>%
      group_by(Date) %>%
      summarise(
        across(contains("period_return_"),
               .fns = ~ sum(., na.rm = T))
      )

    all_returns_raw <-
      Returns_Group_1 %>%
      ungroup() %>%
      mutate(
        Group = as.character(simulation_structure$asset_groups[1])
      ) %>%
      bind_rows(Returns_Group_2 %>%
                  ungroup() %>%
                  mutate(
                    Group = as.character(simulation_structure$asset_groups[2])
                  )
                )%>%
      bind_rows(Returns_Group_3 %>%
                  ungroup() %>%
                  mutate(
                    Group = as.character(simulation_structure$asset_groups[3])
                  )
      )

    return(
      list(
        "all_returns_summary_total" = all_returns_summary_total,
        "all_returns_summary" = all_returns_summary,
        "all_returns_raw" = all_returns_raw
      )
    )

  }

