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

return_structure_db <- "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db"
db_con <- connect_db(return_structure_db)

parameter_groups <-
  DBI::dbGetQuery(db_con,
                  statement = "SELECT DISTINCT sim_id, volatility_factor_stop, volatility_factor_profit, running_volatility_period_max, running_volatility_period_mean, [Asset_Group]
                              FROM Asset_Return_Structure_Sim") %>%
  rename(
    Group = Asset_Group
  )

distinct_group_index <-
  parameter_groups %>%
  distinct(Group) %>%
  mutate(
    Asset_Group =
      case_when(
        Group == "USD_CAD,USD_JPY,USD_MXN,USD_CHF" ~ "Currency_Group",
        Group == "JP225_USD,NAS100_USD,DE30_EUR" ~ "Global_Equity_Group",
        Group == "XAU_USD,XAU_EUR" ~ "Commod_Group"
      )
  )

parameter_groups_wide_vol_stop <-
  parameter_groups %>%
  left_join(distinct_group_index) %>%
  dplyr::select(-Group) %>%
  dplyr::select(sim_id, volatility_factor_stop, Asset_Group) %>%
  mutate(
    pivot_group = paste0("volatility_factor_stop_",Asset_Group )
  ) %>%
  dplyr::select(-Asset_Group) %>%
  pivot_wider(names_from = pivot_group, values_from = volatility_factor_stop)

parameter_groups_wide_vol_profit <-
  parameter_groups %>%
  left_join(distinct_group_index) %>%
  dplyr::select(-Group) %>%
  dplyr::select(sim_id, volatility_factor_profit, Asset_Group) %>%
  mutate(
    pivot_group = paste0("volatility_factor_profit_",Asset_Group )
  ) %>%
  dplyr::select(-Asset_Group) %>%
  pivot_wider(names_from = pivot_group, values_from = volatility_factor_profit)

parameter_groups_wide_run_vol_max <-
  parameter_groups %>%
  left_join(distinct_group_index) %>%
  dplyr::select(-Group) %>%
  dplyr::select(sim_id, running_volatility_period_max, Asset_Group) %>%
  mutate(
    pivot_group = paste0("running_volatility_period_max_",Asset_Group )
  ) %>%
  dplyr::select(-Asset_Group) %>%
  pivot_wider(names_from = pivot_group, values_from = running_volatility_period_max)

parameter_groups_wide_run_vol_mean <-
  parameter_groups %>%
  left_join(distinct_group_index) %>%
  dplyr::select(-Group) %>%
  dplyr::select(sim_id, running_volatility_period_mean, Asset_Group) %>%
  mutate(
    pivot_group = paste0("running_volatility_period_mean_",Asset_Group )
  ) %>%
  dplyr::select(-Asset_Group) %>%
  pivot_wider(names_from = pivot_group, values_from = running_volatility_period_mean)

parameter_groups_wide_all <-
  parameter_groups_wide_vol_stop %>%
  left_join(parameter_groups_wide_vol_profit) %>%
  left_join(parameter_groups_wide_run_vol_max)%>%
  left_join(parameter_groups_wide_run_vol_mean)


db_size <-
  find_db_size(conn = db_con)

db_data_Equity <-
  fast_db_sample(
    conn = db_con,
    samples = 150000,
    max_value = 8763742,
    filter_statement = "WHERE [Asset_Group] = 'JP225_USD,NAS100_USD,DE30_EUR'",
    return_query = FALSE
  )

db_data_Currency <-
  fast_db_sample(
    conn = db_con,
    samples = 150000,
    max_value = 8763742,
    filter_statement = "WHERE [Asset_Group] = 'USD_CAD,USD_JPY,USD_MXN,USD_CHF'",
    return_query = FALSE
  )

db_data_Commod <-
  fast_db_sample(
    conn = db_con,
    samples = 150000,
    max_value = 8763742,
    filter_statement = "WHERE [Asset_Group] = 'XAU_USD,XAU_EUR'",
    return_query = FALSE
  )

db_data <-
  db_data_Equity %>%
  bind_rows(db_data_Commod) %>%
  bind_rows(db_data_Currency)

gc()

summary_data <-
  db_data %>%
  group_by(Date, sim_id) %>%
  summarise(
    across(.cols = contains("period_return_"), .fns = ~ sum(., na.rm = T))
  )

summary_data <-
  summary_data %>%
  left_join(parameter_groups_wide_all)


reg_data <-
  summary_data %>%
  dplyr::select(Date,
                sim_id,
                contains('volatility_factor_stop'),
                contains('volatility_factor_profit'),
                contains('running_volatility_period_max'),
                contains('running_volatility_period_mean'),
                period_return_100_Price) %>%
  mutate(
    volatility_factor_stop_Global_Equity_Group_2 = volatility_factor_stop_Global_Equity_Group^2,
    volatility_factor_profit_Global_Equity_Group_2 = volatility_factor_profit_Global_Equity_Group^2,
    running_volatility_period_max_Global_Equity_Group_2 = running_volatility_period_max_Global_Equity_Group^2,
    running_volatility_period_mean_Global_Equity_Group_2 = running_volatility_period_mean_Global_Equity_Group^2,

    volatility_factor_stop_Currency_Group_2 = volatility_factor_stop_Currency_Group^2,
    volatility_factor_profit_Currency_Group_2 = volatility_factor_profit_Currency_Group^2,
    running_volatility_period_max_Currency_Group_2 = running_volatility_period_max_Currency_Group^2,
    running_volatility_period_mean_Currency_Group_2 = running_volatility_period_mean_Currency_Group^2,

    volatility_factor_stop_Commod_Group_2 = volatility_factor_stop_Commod_Group^2,
    volatility_factor_profit_Commod_Group_2 = volatility_factor_profit_Commod_Group^2,
    running_volatility_period_max_Commod_Group_2 = running_volatility_period_max_Commod_Group^2,
    running_volatility_period_mean_Commod_Group_2 = running_volatility_period_mean_Commod_Group^2
  )

reg_vars <-
  names(reg_data) %>%
  keep(~ str_detect(.x, "volatility_factor_stop|volatility_factor_profit|running_volatility_period_max|running_volatility_period_mean")) %>%
  # keep(~ str_detect(.x, "sim_id")) %>%
  unlist() %>%
  as.character() %>%
  unique()

dependant_var <- "period_return_100_Price"

gc()

lm_form <-
  create_lm_formula(dependant = dependant_var, independant = reg_vars)

LM_model <- lm(data = reg_data %>% filter(!!as.name(dependant_var) != 0),
               formula = lm_form)

summary(LM_model)

Total_Summary_by_Sim_ID <- list()
return_col_of_interest <- "period_return_100_Price"

for (i in 1:2000) {

  tictoc::tic()

  random_sims_to_choose <-
    parameter_groups_wide_all %>%
    pull(sim_id) %>%
    sample(10) %>%
    unique() %>%
    map(
      ~ glue::glue("'{.x}'")
    ) %>%
    unlist() %>%
    paste(collapse = ",")

  query_x <-
    glue::glue("SELECT * FROM Asset_Return_Structure_Sim WHERE [sim_id] IN ({random_sims_to_choose})") %>% as.character()

  db_con <- connect_db(return_structure_db)

  db_data <-
    DBI::dbGetQuery(conn = db_con,
                    query_x)

  DBI::dbDisconnect(db_con)
  rm(db_con)

  gc()

  db_data <-
    db_data %>%
    group_by(sim_id) %>%
    slice_sample(n = 10000) %>%
    ungroup() %>%
    dplyr::select(Date, sim_id, !!as.name(return_col_of_interest))

  summary_data <-
    db_data %>%
    ungroup() %>%
    group_by(Date, sim_id) %>%
    summarise(
      across(.cols = contains("period_return_"), .fns = ~ sum(., na.rm = T))
    )

  worst_down_turn_analysis <-
    summary_data %>%
    group_by(sim_id) %>%
    arrange(Date, .by_group = TRUE) %>%
    group_by(sim_id) %>%
    mutate(
      Final_Return_Cumulative = slider::slide_sum(period_return_100_Price, before = Inf, complete = FALSE, na_rm = TRUE)
    ) %>%
    group_by(sim_id) %>%
    mutate(
      X = Final_Return_Cumulative - lag(Final_Return_Cumulative, 50),
      XX = Final_Return_Cumulative - lag(Final_Return_Cumulative, 100),
      XX2 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 150),
      XX3 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 200),
      XX4 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 400),
      XX5 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 500),
      XX6 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 1000),
      XX7 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 1250),
      XX8 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 2500),
      XX9 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 2750),
      XX10 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 3000),
      XX11 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 3250),
      XX12 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 3500),
      XX13 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 25)
    ) %>%
    group_by(sim_id) %>%
    summarise(
      min0 = min(X, na.rm = T),
      min1 = min(XX, na.rm = T),
      min2 = min(XX2, na.rm = T),
      min3 = min(XX3, na.rm = T),
      min4 = min(XX4, na.rm = T),
      min5 = min(XX5, na.rm = T),
      min6 = min(XX6, na.rm = T),
      min7 = min(XX7, na.rm = T),
      min8 = min(XX8, na.rm = T),
      min9 = min(XX9, na.rm = T),
      min10 = min(XX10, na.rm = T),
      min11 = min(XX11, na.rm = T),
      min12 = min(XX12, na.rm = T),
      min13 = min(XX13, na.rm = T)
    )   %>%
    ungroup() %>%
    pivot_longer(cols = -c(sim_id), names_to = "min_var", values_to = "worst_downturn") %>%
    group_by(sim_id) %>%
    slice_min(worst_downturn) %>%
    ungroup() %>%
    dplyr::select(-min_var)

  summary_data <-
    summary_data %>%
    left_join(parameter_groups_wide_all)

  Total_Summary_by_Sim_ID[[i]] <-
    summary_data %>%
    mutate(
      win_or_loss = ifelse(!!as.name(return_col_of_interest) > 0, 1, 0),
      win_or_loss_10 = ifelse(!!as.name(return_col_of_interest) > 10, 1, 0)
    ) %>%
    group_by(sim_id) %>%
    summarise(
      Returns_Total = sum(!!as.name(return_col_of_interest), na.rm = T),
      win_or_loss = sum(win_or_loss, na.rm = T),
      win_or_loss_10 = sum(win_or_loss_10),
      total_trades = n_distinct(Date)
    ) %>%
    mutate(
      win_or_loss_perc = win_or_loss/total_trades,
      win_or_loss_10_perc = win_or_loss_10/total_trades
    ) %>%
    left_join(worst_down_turn_analysis)

  db_con <- connect_db(return_structure_db)

  append_table_sql_lite(conn = db_con,
                        .data = Total_Summary_by_Sim_ID[[i]],
                        table_name = "return_structure_db_Summary_Sims")

  DBI::dbDisconnect(db_con)
  rm(db_con)

  tictoc::toc()

}


db_con <- connect_db(return_structure_db)

All_Sim_Data <-
  DBI::dbGetQuery(conn = db_con, statement = "SELECT * FROM return_structure_db_Summary_Sims")

All_Sim_Data_Analysis <-
  All_Sim_Data %>%
  group_by(sim_id) %>%
  summarise(Returns_Total_mean = mean(Returns_Total),
            Returns_Total_25 = quantile(Returns_Total, 0.25),
            Returns_Total_75 = quantile(Returns_Total, 0.75),

            win_or_loss_perc_mean = mean(win_or_loss_perc),
            win_or_loss_perc_25 = quantile(win_or_loss_perc, 0.25),
            win_or_loss_perc_75 = quantile(win_or_loss_perc, 0.75),

            win_or_loss_10_perc_mean = mean(win_or_loss_10_perc),
            win_or_loss_10_perc_25 = quantile(win_or_loss_10_perc, 0.25),
            win_or_loss_10_perc_75 = quantile(win_or_loss_10_perc, 0.75))


