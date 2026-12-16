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

#All Statements
trade_statement_GLOBAL_EQUITY <-
  "
 (pnorm_1500_mean_10 > 0.81 & Asset == 'DE30_EUR')|
 (pnorm_1500 > 0.83 & Asset == 'DE30_EUR')|
 (pnorm_2000 > 0.81 & Asset == 'DE30_EUR')|
 (pnorm_1500_port > 0.81 & Asset == 'DE30_EUR')|
 (pnorm_1500_mean_10_port > 0.81 & Asset == 'DE30_EUR')|
 (pnorm_2000_port > 0.81 & Asset == 'DE30_EUR')|
 (pnorm_250 > 0.85 & Asset == 'DE30_EUR')|

  (pnorm_1001_roll_1001_port > 0.81 & Asset == 'SPX500_USD')|
 (pnorm_1500_mean_10_port > 0.83 & Asset == 'SPX500_USD')|
 (pnorm_2000_port > 0.81 & Asset == 'SPX500_USD')|
 (pnorm_500_port > 0.81 & Asset == 'SPX500_USD')|
 (pnorm_1500_port > 0.81 & Asset == 'SPX500_USD')|
 (pnorm_1001_roll_1001 > 0.81 & Asset == 'SPX500_USD')|
 (pnorm_500_roll_500_port > 0.85 & Asset == 'SPX500_USD')|

 (pnorm_1500_roll_1500_port > 0.55 & Asset == 'HK33_HKD')|
 (pnorm_500 > 0.83 & Asset == 'HK33_HKD')|
 (pnorm_500_port > 0.79 & Asset == 'HK33_HKD')|
 (pnorm_1001_port > 0.79 & Asset == 'HK33_HKD')|
 (pnorm_100 > 0.83 & Asset == 'HK33_HKD')|
 (pnorm_1500_port > 0.79 & Asset == 'HK33_HKD')|
 (pnorm_250 > 0.83 & Asset == 'HK33_HKD')|

 (pnorm_500_roll_500_port > 0.63 & Asset == 'XAG_USD')|
 (pnorm_1001_port > 0.83 & Asset == 'XAG_USD')|
 (pnorm_1500_mean_10_port > 0.81 & Asset == 'XAG_USD')|
 (pnorm_500_port > 0.85 & Asset == 'XAG_USD')|
 (pnorm_1500_port > 0.83 & Asset == 'XAG_USD')|
 (pnorm_250 > 0.85 & Asset == 'XAG_USD')|
 (pnorm_100_roll_100 > 0.73 & Asset == 'XAG_USD')|

 (pnorm_1500_port > 0.83 & Asset == 'JP225Y_JPY')|
 (pnorm_2000_port > 0.83 & Asset == 'JP225Y_JPY')|
 (pnorm_1500_mean_10_port > 0.81 & Asset == 'JP225Y_JPY')|
 (pnorm_250_roll_250 > 0.67 & Asset == 'JP225Y_JPY')|
 (pnorm_500_port > 0.85 & Asset == 'JP225Y_JPY')|
 (pnorm_1001_port > 0.83 & Asset == 'JP225Y_JPY')|
 (pnorm_250_port > 0.85 & Asset == 'JP225Y_JPY')|

 (pnorm_500_roll_500 > 0.83 & Asset == 'UK100_GBP')|
 (pnorm_1500_port > 0.83 & Asset == 'UK100_GBP')|
 (pnorm_2000_port > 0.81 & Asset == 'UK100_GBP')|
 (pnorm_1001_port_roll_100 > 0.67 & Asset == 'UK100_GBP')|
 (pnorm_1001_port > 0.85 & Asset == 'UK100_GBP')|
 (pnorm_50_port > 0.83 & Asset == 'UK100_GBP')|
 (pnorm_100_port > 0.85 & Asset == 'UK100_GBP')|

 (pnorm_1001_port_roll_100 > 0.69 & Asset == 'CH20_CHF')|
 (pnorm_1001_port > 0.81 & Asset == 'CH20_CHF')|
 (pnorm_1500 > 0.81 & Asset == 'CH20_CHF')|
 (pnorm_2000_port > 0.79 & Asset == 'CH20_CHF')|
 (pnorm_50_port > 0.83 & Asset == 'CH20_CHF')|
 (pnorm_1500_port > 0.79 & Asset == 'CH20_CHF')|
 (pnorm_100_port > 0.83 & Asset == 'CH20_CHF')|

 (pnorm_1001_port > 0.85)|
 (pnorm_1500_mean_10_port > 0.83)

"
#Done
trade_statement_GLOBAL_EQUITY_FAST <-
  "
  (pnorm_1001_port_roll_100 > 0.71 & Asset == 'EU50_EUR')|
  (pnorm_1001_roll_1001_port > 0.57 & Asset == 'EU50_EUR')|
  (pnorm_100_roll_100 > 0.69 & Asset == 'EU50_EUR')|
  (pnorm_1500_port > 0.81 & Asset == 'EU50_EUR')|

  (pnorm_1001_port_roll_100 > 0.69 & Asset == 'UK100_GBP')|
  # (pnorm_1001_port > 0.75 & Asset == 'UK100_GBP')|

  (pnorm_100_port > 0.85 & Asset == 'DE30_EUR')|
  (pnorm_50_roll_50_port > 0.71 & Asset == 'DE30_EUR')|
  (pnorm_1001_port_roll_100 > 0.71 & Asset == 'DE30_EUR')|
  (pnorm_250_roll_250_port > 0.63 & Asset == 'DE30_EUR')|

  (pnorm_100 > 0.85 & Asset == 'SPX500_USD')|
  (pnorm_1001_roll_1001_port > 0.57 & Asset == 'SPX500_USD')|
  (pnorm_50_roll_50 > 0.71 & Asset == 'SPX500_USD')|
  (pnorm_2000_mean_1000_port > 0.59 & Asset == 'SPX500_USD')|

  (pnorm_250_roll_250_port > 0.59 & Asset == 'CH20_CHF')|
  (pnorm_1500_port > 0.69 & Asset == 'CH20_CHF')|
  (pnorm_1001_port > 0.69 & Asset == 'CH20_CHF')|
  (pnorm_100_port > 0.83 & Asset == 'CH20_CHF')|

  (pnorm_1001_port > 0.83 & Asset == 'JP225Y_JPY')|
  (pnorm_250_port > 0.85 & Asset == 'JP225Y_JPY')|
  (pnorm_1001_port_roll_100 > 0.69 & Asset == 'JP225Y_JPY')|
  (pnorm_1001_roll_1001_port > 0.57 & Asset == 'JP225Y_JPY')|

  (pnorm_1500_mean_10_port > 0.77 & Asset == 'HK33_HKD')|
  (pnorm_1001_port_roll_100 > 0.67 & Asset == 'HK33_HKD')|
  (pnorm_1001_port > 0.79 & Asset == 'HK33_HKD')|
  (pnorm_500_port > 0.77 & Asset == 'HK33_HKD')|

  (pnorm_50 > 0.85 & Asset == 'US2000_USD')|
  (pnorm_250 > 0.85 & Asset == 'US2000_USD')|
  (pnorm_500 > 0.85 & Asset == 'US2000_USD')

  "
#Done
trade_statment_MIXED_NON_V3_NEW_MODEL_Reduced <-
  "
 (pnorm_2000_mean_1000 > 0.61 & Asset == 'XAU_USD')|
 (pnorm_1001_roll_1001_port > 0.61 & Asset == 'XAU_USD')|
 (pnorm_1500_mean_10_port > 0.77 & Asset == 'XAU_USD')|

 (pnorm_2000_mean_1000_port > 0.61 & Asset == 'XAU_USD')|
 (pnorm_2000_port > 0.79 & Asset == 'XAU_USD')|

 (pnorm_500_port > 0.83 & Asset == 'NAS100_USD')|
 (pnorm_250_roll_250_port > 0.65 & Asset == 'NAS100_USD')|
 (pnorm_1001_port > 0.85 & Asset == 'NAS100_USD')|

 (pnorm_2000_mean_1000_roll_2000 > 0.55 & Asset == 'NAS100_USD')|
 (pnorm_2000_mean_1000_port > 0.61 & Asset == 'NAS100_USD')|

 (pnorm_250_port > 0.87 & Asset == 'NAS100_USD')|
 (pnorm_100_roll_100 > 0.77 & Asset == 'NAS100_USD')|
 (pnorm_1001_port > 0.85 & Asset == 'NAS100_USD')|

 (pnorm_1001_roll_1001_port > 0.61 & Asset == 'USD_JPY')|
 (pnorm_500_roll_500_port > 0.61 & Asset == 'USD_JPY')|
 (pnorm_100_port > 0.85 & Asset == 'USD_JPY')|

 (pnorm_2000_roll_2000_port > 0.61 & Asset == 'USD_JPY')|
 (pnorm_1500_roll_1500_port > 0.61 & Asset == 'USD_JPY')|

 (pnorm_1500_mean_10_roll_1500_port > 0.61 & Asset == 'USD_JPY')|
 (pnorm_100_port > 0.85 & Asset == 'USD_JPY')|
 (pnorm_500_roll_500_port > 0.63 & Asset == 'USD_JPY')|

 (pnorm_250_roll_250_port > 0.71 & Asset == 'XCU_USD')|
 (pnorm_1500_mean_10_port > 0.73 & Asset == 'XCU_USD')|
 (pnorm_1500_port > 0.77 & Asset == 'XCU_USD')|

 (pnorm_2000_roll_2000_port > 0.53 & Asset == 'XCU_USD')|
 (pnorm_1001_port_roll_100 > 0.71 & Asset == 'XCU_USD')|

 (pnorm_250 > 0.85 & Asset == 'XCU_USD')|
 (pnorm_500 > 0.85 & Asset == 'XCU_USD')|

 (pnorm_1001_roll_1001 > 0.55 & Asset == 'BTC_USD')|
 (pnorm_2000_mean_1000_port > 0.61 & Asset == 'BTC_USD')|
 (pnorm_1500_roll_1500 > 0.55 & Asset == 'BTC_USD')|

 (pnorm_250_roll_250 > 0.69 & Asset == 'BTC_USD')|
 (pnorm_1500_roll_1500 > 0.53 & Asset == 'BTC_USD')
"

#Done
trade_statement_GAIN_NEG_COR_NON_V3_NEW_MODEL <-
  "
  (pnorm_250_roll_250_port > 0.69 & Asset == 'AUD_JPY')|
  (pnorm_250 > 0.85 & Asset == 'AUD_JPY')|
  (pnorm_100 > 0.85 & Asset == 'AUD_JPY')|
  (pnorm_2000_roll_2000 > 0.57 & Asset == 'AUD_JPY')|
  (pnorm_50_roll_50_port > 0.75 & Asset == 'AUD_JPY')|

  (pnorm_250_roll_250_port > 0.69 & Asset == 'CAD_JPY')|
  (pnorm_2000_mean_1000_port > 0.57 & Asset == 'CAD_JPY')|
  (pnorm_100 > 0.83 & Asset == 'CAD_JPY')|

  (pnorm_250_roll_250_port > 0.69 & Asset == 'GBP_JPY')|
  # (pnorm_error_200_rate_100 > 0.99 & Asset == 'GBP_JPY')|
  (pnorm_50_roll_50_port > 0.75 & Asset == 'GBP_JPY')|
  (pnorm_2000 > 0.81 & Asset == 'GBP_JPY')|
  (pnorm_2000_port > 0.83 & Asset == 'GBP_JPY')|
  (pnorm_1500_mean_10_port > 0.83 & Asset == 'GBP_JPY')|

  (pnorm_250_roll_250_port > 0.69 & Asset == 'NZD_JPY')|
  (pnorm_50_roll_50_port > 0.77 & Asset == 'NZD_JPY')|
  (pnorm_2000_port > 0.83 & Asset == 'NZD_JPY')|
  (pnorm_1500_mean_10_port > 0.83 & Asset == 'NZD_JPY')|
  (pnorm_2000_mean_1000_port > 0.57 & Asset == 'NZD_JPY')|

  (pnorm_2000_mean_1000_port > 0.57)
"
trade_statement_AUD_STOP_10 <-
  "
  (pnorm_50_roll_50_port > 0.77 & Asset == 'AUD_USD')|
  (pnorm_1001_port > 0.83 & Asset == 'AUD_USD')|
  (pnorm_1500_mean_10_port > 0.83 & Asset == 'AUD_USD')|
  (pnorm_500 > 0.85 & Asset == 'AUD_USD')|
  (pnorm_2000_roll_2000 > 0.55 & Asset == 'AUD_NZD')|
  (pnorm_1001_port > 0.83 & Asset == 'NZD_USD')|
  (pnorm_100_roll_100_port > 0.75 & Asset == 'NZD_USD')|
  (pnorm_1500_port > 0.83 & Asset == 'AUD_USD')|
  (pnorm_error_100_rate_50 > 0.99 & Asset == 'AUD_CAD')|
  (pnorm_100_roll_100_port > 0.75 & Asset == 'AUD_USD')|
  (pnorm_1500_mean_10_port > 0.83 & Asset == 'NZD_USD')|
  (pnorm_500_port > 0.85 & Asset == 'NZD_USD')|
  (pnorm_50_roll_50_port > 0.77 & Asset == 'AUD_CAD')|
  (pnorm_2000_mean_1000 > 0.65 & Asset == 'NZD_USD')|
  (pnorm_error_100_rate_50 > 0.99 & Asset == 'AUD_CHF')|
  (pnorm_error_100_rate_100 > 0.99 & Asset == 'AUD_CAD')|
  (pnorm_250_port > 0.83 & Asset == 'AUD_USD')|
  (pnorm_1001_port_roll_100 > 0.79 & Asset == 'AUD_USD')|
  (pnorm_1500_port > 0.83 & Asset == 'NZD_USD')|
  (pnorm_error_75_rate_50 > 0.99 & Asset == 'AUD_CHF')|
  (pnorm_250_port > 0.85 & Asset == 'NZD_USD')|
  (pnorm_2000_mean_1000_roll_2000 > 0.57 & Asset == 'NZD_USD')
"

#altered USD is fine
trade_statement_USD_STOP_10 <-
  "
 (pnorm_1001_roll_1001_port > 0.59 & Asset == 'AUD_USD')|
 (pnorm_2000_mean_1000_roll_2000_port > 0.53 & Asset == 'AUD_USD')|
 (pnorm_2000_roll_2000 > 0.55 & Asset == 'AUD_USD')|

 (pnorm_500_roll_500_port > 0.67 & Asset == 'EUR_GBP')|
 (pnorm_500_port > 0.85 & Asset == 'EUR_GBP')|
 (pnorm_1001_port_roll_100 > 0.81 & Asset == 'EUR_GBP')|

 (pnorm_1001_port_roll_100 > 0.81 & Asset == 'USD_CAD')|
 (pnorm_250_port > 0.87 & Asset == 'USD_CAD')|
 (pnorm_2000_mean_1000_port > 0.61 & Asset == 'USD_CAD')|
 (pnorm_1500_mean_10_roll_1500 > 0.55 & Asset == 'USD_CAD')|
 (pnorm_100_roll_100 > 0.71 & Asset == 'USD_CAD')|
 (pnorm_1001_roll_1001 > 0.57 & Asset == 'USD_CAD')|
 (pnorm_1500_mean_10_port > 0.73 & Asset == 'USD_CAD')|

 (pnorm_1500_roll_1500 > 0.57 & Asset == 'USD_CHF')|
 (pnorm_2000_mean_1000_roll_2000_port > 0.55 & Asset == 'USD_CHF')|
 (pnorm_1500_mean_10_roll_1500 > 0.59 & Asset == 'USD_CHF')|
 (pnorm_100_roll_100 > 0.71 & Asset == 'USD_CHF')|
 (pnorm_1500_port > 0.81 & Asset == 'USD_CHF')|

 (pnorm_2000_mean_1000_roll_2000_port > 0.55 & Asset == 'USD_JPY')|
 (pnorm_2000_roll_2000 > 0.55 & Asset == 'USD_JPY')
"

#Done
trade_statement_MIXED_STOP_3 <-
  "
  (pnorm_1500_roll_1500_port > 0.55 & Asset == 'WTICO_USD')|
  (pnorm_1500_mean_10_roll_1500_port > 0.55 & Asset == 'WTICO_USD')|
  (pnorm_2000_port > 0.75 & Asset == 'WTICO_USD')|
  (pnorm_250_port > 0.79 & Asset == 'WTICO_USD')|
  (pnorm_1500_port > 0.75 & Asset == 'WTICO_USD')|

  (pnorm_500 > 0.77 & Asset == 'XAU_USD')|
  (pnorm_1001 > 0.77 & Asset == 'XAU_USD')|
  (pnorm_500_port > 0.77 & Asset == 'XAU_USD')|
  (pnorm_2000_port > 0.75 & Asset == 'XAU_USD')|

  (pnorm_100 > 0.81 & Asset == 'SPX500_USD')|
  (pnorm_50 > 0.81 & Asset == 'SPX500_USD')|
  (pnorm_50_port > 0.79 & Asset == 'SPX500_USD')|
  (pnorm_50_roll_50 > 0.67 & Asset == 'SPX500_USD')|

  (pnorm_50 > 0.81 & Asset == 'JP225_USD')|
  (pnorm_50_port > 0.77 & Asset == 'JP225_USD')|
  (pnorm_100_port > 0.79 & Asset == 'JP225_USD')|
  (pnorm_100 > 0.81 & Asset == 'JP225_USD')
"
#Not aCTIVE
trade_statement_SOFT_COMM_STOP_15 <-
  "
 (rolling_error_var_pnorm > 0.88 & Asset == 'SUGAR_USD')|
 (rolling_error_var_pnorm > 0.98 & Asset == 'SOYBN_USD')|
 (pnorm_error_75_vs_50_rate_50 > 0.6 & pnorm_error_75_vs_50_rate_50 < 0.99999 & Asset == 'XCU_USD')|
 (pnorm_error_75_vs_50_rate_50 > 0.99 & Asset == 'SUGAR_USD')|
 (pnorm_error_5_rate_50 > 0.999999999999 & Asset == 'WHEAT_USD')|
 (pnorm_error_200_rate_50 > 0.96 & Asset == 'SUGAR_USD')|
 (pnorm_error_200_rate_100 > 0.96 & Asset == 'SUGAR_USD')|
 (pnorm_error_200_rate_100 > 0.99 & Asset == 'SOYBN_USD')|
 (pnorm_error_200_rate_100 > 0.5 & Asset == 'XCU_USD')|
 (pnorm_100 > 0.65 & Asset == 'XCU_USD')|
 (pnorm_error_50_rate_50 > 0.99 & Asset == 'SOYBN_USD')
"
#This one is also fine
trade_statement_ANTI_AUD_NZD_NON_V3_NEW_MODEL <-
  "
  (pnorm_2000_roll_2000 > 0.57 & Asset == 'GBP_AUD')|
  (pnorm_1500_roll_1500 > 0.59 & Asset == 'GBP_AUD')|
  (pnorm_1001_roll_1001_port > 0.61 & Asset == 'GBP_AUD')|
  (pnorm_500_roll_500 > 0.63 & Asset == 'GBP_AUD')|
  (pnorm_1001_roll_1001 > 0.59 & Asset == 'GBP_AUD')|

  (pnorm_250_roll_250 > 0.63 & Asset == 'GBP_AUD')|
  (pnorm_2000_mean_1000_roll_2000 > 0.53 & Asset == 'GBP_AUD')|

  (pnorm_2000_mean_1000_roll_2000_port > 0.57 & Asset == 'XAG_NZD')|
  (pnorm_2000_mean_1000_roll_2000 > 0.53 & Asset == 'XAG_NZD')|
  (pnorm_1500_mean_10_roll_1500_port > 0.59 & Asset == 'XAG_NZD')|
  (pnorm_1500_roll_1500_port > 0.59 & Asset == 'XAG_NZD')|
  (pnorm_250 > 0.83 & Asset == 'XAG_NZD')|
  (pnorm_500 > 0.77 & Asset == 'XAG_NZD')|

  (pnorm_2000_roll_2000 > 0.55 & Asset == 'EUR_NZD')|
  (pnorm_1500_mean_10_roll_1500 > 0.57 & Asset == 'EUR_NZD')|
  (pnorm_2000_roll_2000_port > 0.57 & Asset == 'EUR_NZD')|
  (pnorm_2000_mean_1000_port > 0.61 & Asset == 'EUR_NZD')|
  (pnorm_1500_roll_1500 > 0.55 & Asset == 'EUR_NZD')|

  (pnorm_1001_roll_1001 > 0.63 & Asset == 'EUR_AUD')|
  (pnorm_50_roll_50_port > 0.75 & Asset == 'EUR_AUD')|

  (pnorm_250 > 0.85 & Asset == 'USD_CHF')|
  (pnorm_500 > 0.83 & Asset == 'USD_CHF')|
  (pnorm_1001 > 0.81 & Asset == 'USD_CHF')|
  (pnorm_1001_roll_1001 > 0.59 & Asset == 'USD_CHF')|
  (pnorm_100_roll_100 > 0.69 & Asset == 'USD_CHF')|
  (pnorm_1001_roll_1001_port > 0.61 & Asset == 'USD_CHF')|
  (pnorm_100_roll_100 > 0.69 & Asset == 'USD_CHF')
"
#Done
trade_statement_MIXED_STOP_10_PROF_5_RISK_3 <-
  "
    (pnorm_error_200_rate_50 > 0.99 & Asset == 'USD_JPY')|
    (rolling_error_var_pnorm > 0.99 & Asset == 'USD_JPY')|
    (pnorm_error_100_rate_50 > 0.99 & Asset == 'XAU_USD')|
    (pnorm_error_50_rate_50 > 0.99 & Asset == 'USD_JPY')|
    (pnorm_error_5_rate_100 > 0.99 & Asset == 'USD_JPY')|
    (pnorm_error_20_rate_100 > 0.99 & Asset == 'USD_JPY')|
    (pnorm_2000_roll_2000 > 0.57 & Asset == 'XCU_USD')|
    (pnorm_250_roll_250_port > 0.67 & Asset == 'USD_JPY')|
    (pnorm_error_20_rate_50 > 0.99 & Asset == 'USD_JPY')|
    (pnorm_50_roll_50_port > 0.75 & Asset == 'USD_JPY')|
    (pnorm_error_200_rate_100 > 0.99 & Asset == 'XCU_USD')|
    (pnorm_2000_roll_2000_port > 0.57 & Asset == 'XCU_USD')|
    (pnorm_500_port > 0.83 & Asset == 'XAU_USD')|
    (pnorm_1001_port_roll_100 > 0.77 & Asset == 'BTC_USD')|
    (pnorm_1001_port_roll_100 > 0.77 & Asset == 'NAS100_USD')|
    (pnorm_2000_roll_2000 > 0.55 & Asset == 'XAU_USD')|
    (pnorm_error_5_rate_100 > 0.99 & Asset == 'BTC_USD')|
    (pnorm_100_roll_100_port > 0.73 & Asset == 'BTC_USD')|
    (pnorm_1500_roll_1500 > 0.59 & Asset == 'XCU_USD')|
    (pnorm_100_roll_100 > 0.75 & Asset == 'XAU_USD')|
    (pnorm_error_5_rate_50 > 0.99 & Asset == 'XAU_USD')|
    (pnorm_500_roll_500 > 0.61 & Asset == 'XAU_USD')|
    (pnorm_1500 > 0.81 & Asset == 'XCU_USD')|
    (pnorm_500_roll_500 > 0.63 & Asset == 'XCU_USD')|
    (rolling_error_var_pnorm > 0.97 & Asset == 'XCU_USD')|
    (pnorm_error_75_rate_50 > 0.99 & Asset == 'BTC_USD')|
    (pnorm_1001_roll_1001 > 0.61 & Asset == 'XCU_USD')|
    (pnorm_error_20_rate_100 > 0.99 & Asset == 'BTC_USD')|
    (pnorm_2000_roll_2000_port > 0.55 & Asset == 'NAS100_USD')|
    (pnorm_error_50_rate_50 > 0.99 & Asset == 'BTC_USD')|
    (pnorm_error_100_rate_100 > 0.99 & Asset == 'NAS100_USD')|
    (pnorm_500_roll_500_port > 0.61 & Asset == 'XAU_USD')|
    (pnorm_2000_roll_2000_port > 0.57 & Asset == 'XAU_USD')|
    (pnorm_250_roll_250_port > 0.65 & Asset == 'NAS100_USD')|
    (pnorm_error_75_vs_50_rate_50 > 0.99 & Asset == 'NAS100_USD')|
    (pnorm_100_roll_100_port > 0.71 & Asset == 'NAS100_USD')|
    (pnorm_error_20_rate_50 > 0.99 & Asset == 'BTC_USD')|
    (pnorm_error_200_rate_100 > 0.97 & Asset == 'NAS100_USD')|
    (pnorm_error_20_rate_100 > 0.95 & Asset == 'NAS100_USD')|
    (pnorm_250_roll_250_port > 0.59 & Asset == 'BTC_USD')
"


# FAST_EQUITY_EXPNDED_ONLY_FAST_NON_V3 ------------------------------------

tictoc::tic()
model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "SPX500_USD",
        "CH20_CHF",
        "DE30_EUR",
        "XAU_USD",
        "XAG_USD",
        "HK33_HKD",
        "JP225Y_JPY",
        "UK100_GBP"
      ) %>% unique(),
    stop_factor_var = 5,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-11-01",
    # profit_factor_var = 60,
    profit_factor_var = 80,
    risk_dollar_value_var = 5,
    end_period = 132,
    trade_direction = "Long",
    end_point_loss = -5,
    # end_point_profit = 55,
    end_point_profit = 75,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    # file_name = "EQUITY_EXPNDED_ONLY_NON_V3_NEW_MODEL",
    file_name = "EQUITY_GOLD_EXPNDED_ONLY_NON_V3_NEW_MODEL",
    training_date = "2022-02-01",
    testing_date ="2021-11-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300,400 ,50, 150, 250, 350, 25, 500),
    lag_dependant = 132 + 1,
    auto_cor_cols = 20,
    cor_skip_periods = c(1,2,4,5,6,8,10),
    periods_to_use_deviation = c(1,10,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(50,75,100),

    run_additional_calc = FALSE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )
tictoc::toc()

analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_GLOBAL_EQUITY))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

write_table_sql_lite(.data = analyse_performance %>%
                       mutate(algo_name = "EQUITY_GOLD_EXPNDED_ONLY_NON_V3_NEW_MODEL"),
                     conn = upload_results_con,
                     table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)
# MIXED_NON_V3_NEW_MODEL --------------------------------------------------
model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "SPX500_USD",
        "CH20_CHF",
        "DE30_EUR",
        "EU50_EUR",
        "US2000_USD",
        "HK33_HKD",
        "JP225Y_JPY",
        "UK100_GBP"
      ) %>% unique(),
    stop_factor_var = 3,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-11-01",
    profit_factor_var = 6,
    risk_dollar_value_var = 5,
    end_period = 132,
    trade_direction = "Long",
    end_point_loss = -5,
    end_point_profit = 10,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    file_name = "FAST_EQUITY_EXPNDED_ONLY_FAST_NON_V3",
    training_date = "2022-02-01",
    testing_date ="2021-11-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300, 50, 150, 250, 350, 25, 500),
    lag_dependant = 132 + 1,
    auto_cor_cols = 20,
    cor_skip_periods = c(1,2,4,5,6,8,10),
    periods_to_use_deviation = c(1,10,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(50,75 ,100),

    run_additional_calc = FALSE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )

analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_GLOBAL_EQUITY_FAST))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                       mutate(algo_name = "FAST_EQUITY_EXPNDED_ONLY_FAST_NON_V3"),
                     conn = upload_results_con,
                     table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)

# MIXED_NON_V3_NEW_MODEL_Reduced-------------------------------------------------------------
model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "XAU_USD",
        "BTC_USD",
        "XCU_USD",
        "USD_JPY",
        "NAS100_USD"
      ) %>% unique(),
    # stop_factor_var = 10,
    stop_factor_var = 5,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-11-01",
    profit_factor_var = 100,
    risk_dollar_value_var = 3,
    # risk_dollar_value_var = 5,
    end_period = 132,
    trade_direction = "Long",
    # end_point_loss = -5,
    # end_point_profit = 50,
    end_point_loss = -3,
    end_point_profit = 60,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    file_name = "MIXED_NON_V3_NEW_MODEL_Reduced",
    training_date = "2022-02-01",
    testing_date ="2021-11-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300, 50, 150, 250, 350, 25, 500),
    lag_dependant = 132 + 1,
    auto_cor_cols = 2,
    cor_skip_periods = c(1),
    periods_to_use_deviation = c(1,10,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(50,75 ,100),
    run_additional_calc = TRUE,

    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )

analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statment_MIXED_NON_V3_NEW_MODEL_Reduced))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                        mutate(algo_name = "MIXED_NON_V3_NEW_MODEL_Reduced"),
                      conn = upload_results_con,
                      table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)

#GAIN_NEG_COR_NON_V3_NEW_MODEL----------------------------------------------------------------

model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "CAD_JPY",
        "NZD_JPY",
        "AUD_JPY",
        "GBP_JPY"
      ) %>% unique(),
    stop_factor_var = 10,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-01-01",
    profit_factor_var = 15,
    risk_dollar_value_var = 3,
    end_period = 132,
    trade_direction = "Long",
    end_point_loss = -3,
    end_point_profit = 4.5,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    file_name = "GAIN_NEG_COR_NON_V3_NEW_MODEL",
    training_date = "2021-02-01",
    testing_date ="2021-01-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300,400 ,50, 150, 250, 350, 25, 500, 10),
    lag_dependant = 132 + 1,
    auto_cor_cols = 5,
    cor_skip_periods = c(1,2,3),
    periods_to_use_deviation = c(5,10,15,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(10,25,50,75,100),

    run_additional_calc = FALSE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )

analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_GAIN_NEG_COR_NON_V3_NEW_MODEL))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                        mutate(algo_name = "GAIN_NEG_COR_NON_V3_NEW_MODEL"),
                      conn = upload_results_con,
                      table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)

# single_asset_model_trades_AUD_STOP_10 -----------------------------------

tictoc::tic()
model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "NZD_USD",
        "AUD_CAD",
        "AUD_USD",
        "AUD_NZD",
        "AUD_CHF"
      ) %>% unique(),
    stop_factor_var = 10,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-11-01",
    profit_factor_var = 15,
    risk_dollar_value_var = 5,
    end_period = 132,
    trade_direction = "Long",
    end_point_loss = -5,
    end_point_profit = 7.25,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    # file_name = "EQUITY_EXPNDED_ONLY_NON_V3_NEW_MODEL",
    file_name = "AUD_ONLY_STOP_10_PROF_15_NON_V3_NEW_MODEL",
    training_date = "2022-02-01",
    testing_date ="2021-11-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300,400 ,50, 150, 250, 350, 25, 500),
    lag_dependant = 132 + 1,
    auto_cor_cols = 10,
    cor_skip_periods = c(1,2,4,5),
    periods_to_use_deviation = c(1,10,15,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(25,50,75,100, 150, 200, 250),

    run_additional_calc = TRUE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )

analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_AUD_STOP_10))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                        mutate(algo_name = "AUD_ONLY_STOP_10_PROF_15_NON_V3_NEW_MODEL"),
                      conn = upload_results_con,
                      table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)

# single_asset_model_trades_USD_STOP_10 -----------------------------------

model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "AUD_USD",
        "EUR_GBP",
        "USD_CHF",
        "USD_CAD",
        "USD_JPY"
      ) %>% unique(),
    stop_factor_var = 10,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-01-01",
    profit_factor_var = 10,
    risk_dollar_value_var = 5,
    end_period = 132,
    trade_direction = "Long",
    end_point_loss = -5,
    end_point_profit = 5,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    # file_name = "EQUITY_EXPNDED_ONLY_NON_V3_NEW_MODEL",
    file_name = "USD_ONLY_STOP_10_PROF_10_NON_V3_NEW_MODEL",
    training_date = "2021-02-01",
    testing_date ="2021-01-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300,400 ,50, 150, 250, 350, 25, 500),
    lag_dependant = 132 + 1,
    auto_cor_cols = 5,
    cor_skip_periods = c(1,2,3),
    periods_to_use_deviation = c(1,5,10,15,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(25,50,75,100),

    run_additional_calc = TRUE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )

analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_USD_STOP_10))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                        mutate(algo_name = "USD_ONLY_STOP_10_PROF_10_NON_V3_NEW_MODEL"),
                      conn = upload_results_con,
                      table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)

# single_asset_model_trades_MIXED_STOP_3 ----------------------------------

model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "XAU_USD",
        "SPX500_USD",
        "WTICO_USD",
        "EU50_EUR",
        "JP225_USD"
      ) %>% unique(),
    stop_factor_var = 3,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2024-01-01",
    profit_factor_var = 6,
    risk_dollar_value_var = 5,
    end_period = 132,
    trade_direction = "Long",
    end_point_loss = -5,
    end_point_profit = 10,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    # file_name = "EQUITY_EXPNDED_ONLY_NON_V3_NEW_MODEL",
    file_name = "MIXED_LONG_TRAIN_NON_V3_NEW_MODEL",
    training_date = "2025-07-01",
    testing_date ="2024-01-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300,400 ,50, 150, 250, 350, 25, 500, 10),
    lag_dependant = 132 + 1,
    auto_cor_cols = 5,
    cor_skip_periods = c(1,2,3),
    periods_to_use_deviation = c(5,10,15,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(10,25,50,75,100),

    run_additional_calc = TRUE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )


analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_MIXED_STOP_3))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                        mutate(algo_name = "MIXED_LONG_TRAIN_NON_V3_NEW_MODEL"),
                      conn = upload_results_con,
                      table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)

# ANTI_AUD_NZD_NON_V3_NEW_MODEL -------------------------------------------

model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "EUR_NZD",
        "GBP_AUD",
        "USD_CHF",
        "EUR_AUD",
        "XAG_NZD"
      ) %>% unique(),
    # stop_factor_var = 15,
    stop_factor_var = 15,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-01-01",
    # profit_factor_var = 5,
    profit_factor_var = 5,
    risk_dollar_value_var = 5,
    end_period = 132,
    trade_direction = "Long",
    # end_point_loss = -5,
    # end_point_profit = 2.5,
    end_point_loss = -5,
    end_point_profit = 1.6,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    # file_name = "EQUITY_EXPNDED_ONLY_NON_V3_NEW_MODEL",
    file_name = "ANTI_AUD_NZD_NON_V3_NEW_MODEL",
    training_date = "2021-02-01",
    testing_date ="2021-01-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300,400 ,50, 150, 250, 350, 25, 500, 10),
    lag_dependant = 132 + 1,
    auto_cor_cols = 5,
    cor_skip_periods = c(1,2,3),
    periods_to_use_deviation = c(5,10,15,20,30,40,50, 60, 70, 80, 90, 100),
    mean_periods_deviation = c(10,25,50,75,100),

    run_additional_calc = TRUE,
    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )

analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_ANTI_AUD_NZD_NON_V3_NEW_MODEL))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                        mutate(algo_name = "ANTI_AUD_NZD_NON_V3_NEW_MODEL"),
                      conn = upload_results_con,
                      table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)

# MIXED_STOP_10_PROF_5_RISK_3-------------------------------------------------------------
model_predicted_data <-
  portfolio_no_V3_New_algo_pnorm_version(
    assets_to_port =
      c(
        "XAU_USD",
        "BTC_USD",
        "XCU_USD",
        "USD_JPY",
        "NAS100_USD"
      ) %>% unique(),
    stop_factor_var = 10,
    currency_conversion = currency_conversion,
    asset_infor = asset_infor,
    db_location = db_location,
    start_date = "2021-11-01",
    profit_factor_var = 5,
    risk_dollar_value_var = 3,
    end_period = 132,
    trade_direction = "Long",
    end_point_loss = -3,
    end_point_profit = 1.5,
    regression_length = 25000,
    direct_return_cols = 24,
    lag_value_error = 132 + 1,
    low_to_price_lengths = c(400),
    cor_period = c(50),
    dependant_var = "Final_Return",
    save_location = "C:/Users/nikhi/Documents//trade_data/Day_Trader_Cor_Continuous_Models/",
    file_name = "MIXED_NON_V3_NEW_MODEL_STOP_10_PROF_5_RISK_3",
    training_date = "2022-02-01",
    testing_date ="2021-11-01",
    xtnd_ss_cols_PR_cols = c(1,5,10,15, 20, 25, 30,35, 40,45, 50,55, 60,65, 70, 75,80, 90, 100,110, 120, 130),
    xtnd_ss_cols_BR_periods = c(100,200,300, 50, 150, 250, 350, 25, 500),
    lag_dependant = 132 + 1,
    auto_cor_cols = 3,
    cor_skip_periods = c(1),
    periods_to_use_deviation = c(1,10,20,30,40,50),
    mean_periods_deviation = c(50),
    run_additional_calc = TRUE,

    estimate_trades = FALSE,
    trade_statement = NULL,
    current_time = current_time
  )


analyse_performance <-
  model_predicted_data %>%
  mutate(
    trade_col = eval(parse(text = trade_statement_MIXED_STOP_10_PROF_5_RISK_3))
  ) %>%
  mutate(
    trade_col = case_when(trade_col == TRUE ~ "Long", TRUE ~ "No Trade")
  )

control <-
  analyse_performance %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Control")

analyse_performance <-
  analyse_performance %>%
  filter(trade_col == "Long") %>%
  group_by(Date) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  arrange(Date) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return)) %>%
  mutate(trade_col = "Long")

upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

append_table_sql_lite(.data = analyse_performance %>%
                        mutate(algo_name = "MIXED_NON_V3_NEW_MODEL_STOP_10_PROF_5_RISK_3"),
                      conn = upload_results_con,
                      table_name = "real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
rm(upload_results_con)

rm(model_predicted_data, model_predicted_data_raw, analyse_performance, control, trade_statment)
