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



# Connecting to DB Path Initial -------------------------------------------
return_structure_db <- "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db"


# FLAGGED FOR FUNCTION: Getting Parameter Groupings -----------------------------------

parameter_groups_wide_all <-
  get_3_Asset_Parameter_Groups(
    return_structure_db = return_structure_db,
    Currency_Group_Assets = "USD_CAD,USD_JPY,USD_MXN,USD_CHF",
    Equity_Group_Assets = "JP225_USD,NAS100_USD,DE30_EUR",
    Commod_Group_Assets = "XAU_USD,XAU_EUR"
  )


# Random Summary Simulations for Analysis ---------------------------------

periods_wanted_vec = c(100,100,100)
risk_dollar_value_vec = c(5,5,5)
profit_multiple_vec = c(1,1,1)
Raw_sim_Summaries <-
  Get_3_Asset_Summ_FROM_SIMS(
    return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
    minimum_ratio_for_upload = 3,
    minimum_return_for_upload = 6000
  ) %>%
  left_join(parameter_groups_wide_all)

Indices_Metals_Bonds[[1]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = "2019-06-01",
    end_date = "2020-05-30",
    time_frame = "H1",
    bid_or_ask = "ask",
    assets =   assets_to_port
  ) %>%
  distinct()
Indices_Metals_Bonds[[2]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = "2019-06-01",
    end_date = "2020-05-30",
    time_frame = "H1",
    bid_or_ask = "bid",
    assets =   assets_to_port
  ) %>%
  distinct()

Out_Of_Sample_1 <- list()

for (i in 1:dim(Raw_sim_Summaries)[1] ) {

  random_Letters <-
    c('A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'N', 'O', 'P', 'Q', 'R', 'S') %>%
    sample(5) %>%
    paste(collapse = "")

  random_numbers <-
    seq(1,9999) %>%
    as.character() %>%
    sample(5) %>%
    paste(collapse = "")

  volatility_factor_stop_vec <-
    c(Raw_sim_Summaries$volatility_factor_stop_Currency_Group[i],
      Raw_sim_Summaries$volatility_factor_stop_Global_Equity_Group[i],
      Raw_sim_Summaries$volatility_factor_stop_Commod_Group[i])

  volatility_factor_profit_vec <-
    c(Raw_sim_Summaries$volatility_factor_profit_Currency_Group[i],
      Raw_sim_Summaries$volatility_factor_profit_Global_Equity_Group[i],
      Raw_sim_Summaries$volatility_factor_profit_Commod_Group[i])

  running_volatility_period_max_vec <-
    c(Raw_sim_Summaries$running_volatility_period_max_Currency_Group[i],
      Raw_sim_Summaries$running_volatility_period_max_Global_Equity_Group[i],
      Raw_sim_Summaries$running_volatility_period_max_Commod_Group[i])

  running_volatility_period_mean_vec <-
    c(Raw_sim_Summaries$running_volatility_period_mean_Currency_Group[i],
      Raw_sim_Summaries$running_volatility_period_mean_Global_Equity_Group[i],
      Raw_sim_Summaries$running_volatility_period_mean_Commod_Group[i])


  Out_Of_Sample_1[[i]] <-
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
    ) %>%
    pluck("all_returns_summary") %>%
    mutate(sim_id =  Raw_sim_Summaries$sim_id[i])

}

Out_Of_Sample_1_dfr <-
  Out_Of_Sample_1 %>%
  map_dfr(bind_rows)

Out_Of_Sample_1_summary <- list()

for (i in 1:100) {
  Out_Of_Sample_1_summary[[i]] <-
    get_3Group_Return_Structure_Summarise(
      db_data = Out_Of_Sample_1_dfr,
      parameter_groups_wide_all = Raw_sim_Summaries,
      returns_sampled = 10000,
      return_col_of_interest = "period_return_100_Price"
    )
}

Out_Of_Sample_1_summary_dfr <-
  Out_Of_Sample_1_summary %>%
  map_dfr(bind_rows) %>%
  group_by(sim_id) %>%
  summarise(
    sim_number = n(),
    Returns_Total_mean = mean(Returns_Total),
    Returns_Total_25 = quantile(Returns_Total, 0.25),
    Returns_Total_75 = quantile(Returns_Total, 0.75),

    win_or_loss_perc_mean = mean(win_or_loss_perc),
    win_or_loss_perc_25 = quantile(win_or_loss_perc, 0.25),
    win_or_loss_perc_75 = quantile(win_or_loss_perc, 0.75),

    win_or_loss_10_perc_mean = mean(win_or_loss_10_perc),
    win_or_loss_10_perc_25 = quantile(win_or_loss_10_perc, 0.25),
    win_or_loss_10_perc_75 = quantile(win_or_loss_10_perc, 0.75),

    worst_downturn_mean = mean(worst_downturn, na.rm = T),
    worst_downturn_25 = quantile(worst_downturn, 0.25 ,na.rm = T)) %>%
  mutate(
    Ratio_Mean = abs(Returns_Total_mean/worst_downturn_mean),
    Ratio_Mean_25 = abs(Returns_Total_mean/worst_downturn_25)
  )


# LM Predicted Best Results -------------------------------------------------

parameter_groups_wide_all <-
  get_3_Asset_Parameter_Groups(
    return_structure_db = return_structure_db,
    Currency_Group_Assets = "USD_CAD,USD_JPY,USD_MXN,USD_CHF",
    Equity_Group_Assets = "JP225_USD,NAS100_USD,DE30_EUR",
    Commod_Group_Assets = "XAU_USD,XAU_EUR"
  )

Get_3_Asset_Summary_Simulations(
  parameter_groups_wide_all = parameter_groups_wide_all,
  return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
  return_col_of_interest = "period_return_200_Price",
  num_of_sims = 5000,
  sampled_sims = 25,
  returns_sampled = 1000,
  create_new_table = TRUE
)

gc()


Get_3_Asset_Summ_LM_Pred_with_Upld(
  parameter_groups_wide_all = parameter_groups_wide_all,
  return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
  start_prof_stop_index = 2,
  end_prof_stop_index = 10,
  start_RUNNING_VOL_MAX_index = 40,
  end_RUNNING_VOL_MAX_index = 500,
  RUNNING_VOL_MAX_SEQ_INCRE = 50,
  upload_db_path = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_LM_PARAM_SIM.db",
  upload_create_new_table = TRUE,
  minimum_ratio_for_upload = 3.5,
  minimum_return_for_upload = 6000
)

Get_3_Asset_Summ_LM_Pred_with_Upld(
  parameter_groups_wide_all = parameter_groups_wide_all,
  return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
  start_prof_stop_index = 1,
  end_prof_stop_index = 15,
  start_RUNNING_VOL_MAX_index = 40,
  end_RUNNING_VOL_MAX_index = 100,
  RUNNING_VOL_MAX_SEQ_INCRE = 50,
  upload_db_path = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_LM_PARAM_SIM.db",
  upload_create_new_table = FALSE,
  minimum_ratio_for_upload = 3.5,
  minimum_return_for_upload = 6000
)


Get_3_Asset_Summ_LM_Pred_with_Upld(
  parameter_groups_wide_all = parameter_groups_wide_all,
  return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
  start_prof_stop_index = 16,
  end_prof_stop_index = 30,
  start_RUNNING_VOL_MAX_index = 200,
  end_RUNNING_VOL_MAX_index = 300,
  RUNNING_VOL_MAX_SEQ_INCRE = 50,
  upload_db_path = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_LM_PARAM_SIM.db",
  upload_create_new_table = FALSE,
  minimum_ratio_for_upload = 3.5,
  minimum_return_for_upload = 6000
)


db_con <-
  connect_db("C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_LM_PARAM_SIM.db")

LM_sim_Summaries <-
  DBI::dbGetQuery(conn = db_con,
                  statement = "SELECT * FROM Asset_Return_Structure_LM_PARAM_SIM")

DBI::dbDisconnect(db_con)
rm(db_con)

# LM using Raw Data Pre-Summary Simulations -------------------------------------------------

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



