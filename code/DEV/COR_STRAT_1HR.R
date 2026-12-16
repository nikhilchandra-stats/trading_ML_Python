helpeR::load_custom_functions()

all_aud_symbols <- get_oanda_symbols() %>%
  keep(~ str_detect(.x, "AUD")|str_detect(.x, "USD_SEK|USD_NOK|USD_HUF|USD_ZAR|USD_CNY|USD_MXN"))
asset_infor <- get_instrument_info()
aud_assets <- read_all_asset_data_intra_day(
  asset_list_oanda = all_aud_symbols,
  save_path_oanda_assets = "C:/Users/nikhi/Documents//trade_data//oanda_data/",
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
#---------------------Data
load_custom_functions()
db_location = "C:/Users/nikhi/Documents//Asset Data/Oanda_Asset_Data_Most_Assets_2025-09-13.db"
start_date = "2016-01-01"
training_date = "2026-11-20"
end_date = today() %>% as.character()
Indices_Metals_Bonds <- list()

# assets_to_port =
#   c(
#     "NAS100_USD",
#     "US2000_USD",
#     "AU200_AUD",
#     'JP225_USD',
#     "DE30_EUR",
#     "XAU_USD",
#     "XAU_EUR",
#     "XAU_GBP",
#     "XAG_USD",
#     "XAG_EUR",
#     "XAG_GBP",
#     "USD_JPY",
#     "USD_CAD",
#     "USD_CHF",
#     "USD_SEK",
#     "EUR_USD",
#     "GBP_USD",
#     "EUR_GBP"
#   ) %>% unique()

assets_to_port <- c("NAS100_USD", "XAU_USD",
                    "USD_JPY", "USD_CAD", "USD_CHF", "USD_SEK")

assets_to_port_short <- c("NAS100_USD", "XAU_USD")
assets_to_port_long <- c("USD_JPY", "USD_CAD", "USD_CHF", "USD_SEK")

stop_factor_var = 4
profit_factor_var = 8
stop_factor_var_long = 12
profit_factor_var_long = 24
risk_dollar_value_var = 4
end_period = 132
trade_direction = "Long"
end_point_loss = -4
end_point_profit = 8
end_point_loss_long = -4
end_point_profit_long = 8

Indices_Metals_Bonds[[1]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = start_date,
    end_date = as.character(today() + days(30)),
    time_frame = "H1",
    bid_or_ask = "ask",
    assets =   assets_to_port
  ) %>%
  distinct()
Indices_Metals_Bonds[[2]] <-
  get_db_data_quickly_algo(
    db_location = db_location,
    start_date = start_date,
    end_date = as.character(today() + days(30)),
    time_frame = "H1",
    bid_or_ask = "bid",
    assets =   assets_to_port
  ) %>%
  distinct()

Indices_Metals_Bonds[[1]] <- Indices_Metals_Bonds[[1]] %>% filter(Date <= training_date)
Indices_Metals_Bonds[[2]] <- Indices_Metals_Bonds[[2]] %>% filter(Date <= training_date)

portfolio_data_train_short <-
  get_portfolio_model_fast_summed_port_optimised(
    asset_data = Indices_Metals_Bonds %>% map(~ .x %>% filter(Date < training_date)),
    asset_of_interest = assets_to_port_short,
    stop_factor_var = stop_factor_var,
    profit_factor_var = profit_factor_var,
    risk_dollar_value_var = risk_dollar_value_var,
    end_period = end_period,
    time_frame = "H1",
    trade_direction = trade_direction,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    end_point_loss = end_point_loss,
    end_point_profit = end_point_profit,
    sum_as_portfolio = TRUE,

    overwrite_volume = NULL,
    min_volume_only = FALSE,
    return_only_interested_col = FALSE,
    return_only_Final = TRUE
  )

portfolio_data_train_long <-
  get_portfolio_model_fast_summed_port_optimised(
    asset_data = Indices_Metals_Bonds %>% map(~ .x %>% filter(Date < training_date)),
    asset_of_interest = assets_to_port_long,
    stop_factor_var = stop_factor_var_long,
    profit_factor_var = profit_factor_var_long,
    risk_dollar_value_var = risk_dollar_value_var,
    end_period = end_period,
    time_frame = "H1",
    trade_direction = trade_direction,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    end_point_loss = end_point_loss_long,
    end_point_profit = end_point_profit_long,
    sum_as_portfolio = TRUE,

    overwrite_volume = NULL,
    min_volume_only = FALSE,
    return_only_interested_col = FALSE,
    return_only_Final = TRUE
  )

portfolio_data_train <-
  portfolio_data_train_short %>%
  bind_rows(portfolio_data_train_long)

rm(portfolio_data_train_short, portfolio_data_train_long)
gc()

all_cor_data_combined <-
  get_all_cor_data_combined(
    return_data = portfolio_data_train,
    assets_to_port = assets_to_port,
    col_for_use = 'period_return_132_Price',
    cor_period = 100,
    lag_used = 133,
    pnorm_period = 100,
    run_cumulative_sum = FALSE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = now() %>% as_datetime()
  )


trade_statment <-
  "

  # Long 12,24  Short 4,8
  (Asset1 == 'NAS100_USD' & Asset2 == 'XAU_USD' & cor_100_pnorm_100 > 0.85)|
  (Asset1 == 'NAS100_USD' & Asset2 == 'USD_CAD' & cor_100_pnorm_100 < 0.1)|
  (Asset1 == 'NAS100_USD' & Asset2 == 'USD_SEK' & cor_100_pnorm_100 < 0.075)|
  (Asset1 == 'NAS100_USD' & Asset2 == 'USD_CHF'
    & cor_100_pnorm_100 > 0.015 & cor_100_pnorm_100 < 0.1 )|

  (Asset1 == 'XAU_USD' & Asset2 == 'USD_CAD' & cor_100_pnorm_100 > 0.75 )|
  (Asset1 == 'XAU_USD' & Asset2 == 'USD_SEK' & cor_100_pnorm_100 < 0.15 )|

  (Asset1 == 'XAU_USD' & Asset2 == 'USD_JPY' & cor_100_pnorm_100 > 0.875 )|
  (Asset1 == 'XAU_USD' & Asset2 == 'USD_JPY' & cor_100_pnorm_100 < 0.125 )
  # (Asset1 == 'XAU_USD' & Asset2 == 'USD_JPY' & cor_100_pnorm_100 < 0.2 )
  # (Asset1 == 'NAS100_USD' & Asset2 == 'USD_JPY' & cor_100_pnorm_100 > 0.9 )|
  # (Asset1 == 'NAS100_USD' & Asset2 == 'USD_JPY' & cor_100_pnorm_100 < 0.1 )
  "

date_filter <- '2020-11-01'
asset1_filt <- c("XAU_USD")
asset2_filt <- c("USD_JPY")

analyse_performance <-
  all_cor_data_combined %>%
  filter(Date <= date_filter) %>%
  # filter(Date >= "2026-01-01") %>%
  # filter(
  #     Asset1 == 'XAU_USD',
  #     Asset2 == 'XAG_USD'
  # ) %>%
  filter(Asset1 %in%  asset1_filt )%>%
  filter(Asset2 %in% asset2_filt ) %>%
  group_by(Asset2) %>%
  mutate(
    trade_col = eval(parse(text = trade_statment))
  ) %>%
  ungroup() %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(combined_sum)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(combined_sum)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

dim(control)[1]
dim(analyse_performance)[1]


analyse_performance %>%
  bind_rows(control) %>%
  ggplot(aes(x = Date, y = Final_Return_Cumulative
             ,color = trade_col
  )) +
  geom_line() +
  geom_hline(yintercept = 0, linetype = "dashed", color = 'darkred') +
  facet_wrap(.~trade_col, scales = "free") +
  theme_minimal() +
  scale_y_continuous(n.breaks = 20) +
  theme(legend.position = "bottom")


all_cor_data_combined %>%
  filter(Date <= date_filter) %>%
  # filter(
  #     Asset1 == 'XAG_USD',
  #     Asset2 == 'USD_JPY'
  # ) %>%
  filter(Asset1 %in%  asset1_filt )%>%
  filter(Asset2 %in% asset2_filt ) %>%
  mutate(
    trade_col = eval(parse(text = trade_statment))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  ) %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(combined_sum, na.rm = T)) %>%
  ungroup() %>%
  arrange(Date, .by_group = TRUE) %>%
  mutate(
    Final_Return_Cumulative = cumsum(Final_Return)
  ) %>%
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
  mutate(Asset = 'Portfolio') %>%
  pivot_longer(cols = -c(Asset), names_to = "min_var", values_to = "worst_downturn") %>%
  slice_min(worst_downturn) %>%
  ungroup() %>%
  dplyr::select(-min_var)



