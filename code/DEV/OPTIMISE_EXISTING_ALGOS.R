helpeR::load_custom_functions()


upload_results_con <-
  connect_db("C:/Users/nikhi/Documents/trade_data/real_results_new_algo.db")

all_result_data <-
  DBI::dbGetQuery(conn = upload_results_con,
                  statement = "SELECT * FROM real_results_new_algo")

DBI::dbDisconnect(upload_results_con)
gc()
rm(upload_results_con)

all_result_data_sum <-
  all_result_data %>%
  mutate(Date = as_datetime(Date)) %>%
  group_by(Date, trade_col, algo_name) %>%
  summarise(Final_Return = sum(Final_Return)) %>%
  ungroup() %>%
  mutate(Date = as_datetime(Date)) %>%
  group_by(trade_col, algo_name) %>%
  arrange(Date, .by_group = TRUE) %>%
  group_by(trade_col, algo_name) %>%
  mutate(Final_Return_Cumulative = cumsum(Final_Return))  %>%
  ungroup()

distinct_algos <-
  all_result_data_sum %>%
  distinct(algo_name) %>%
  pull(algo_name)


algo_correlation_data <-
  get_algo_cor_info(
  return_data = all_result_data_sum,
  assets_to_port =distinct_algos,
  col_for_use = 'Final_Return',
  cor_period = 250,
  lag_used = 132,
  pnorm_period = 250,
  estimate_trades = FALSE,
  trade_statement = NULL,
  run_cumulative_sum = FALSE,
  current_time = now() %>% as_datetime()
)


trade_statment <-
  "
  (cor_250 < -0.25 &
    Asset1 == 'EQUITY_GOLD_EXPNDED_ONLY_NON_V3_NEW_MODEL' &
    Asset2 == 'GAIN_NEG_COR_NON_V3_NEW_MODEL'
    )|
   (cor_250 < 0 &
    Asset1 == 'EQUITY_GOLD_EXPNDED_ONLY_NON_V3_NEW_MODEL' &
    Asset2 == 'USD_ONLY_STOP_10_PROF_10_NON_V3_NEW_MODEL'
    )
  "

date_filter <- '2026-11-01'
asset1_filt <- c("EQUITY_GOLD_EXPNDED_ONLY_NON_V3_NEW_MODEL")
asset2_filt <- c("GAIN_NEG_COR_NON_V3_NEW_MODEL", "USD_ONLY_STOP_10_PROF_10_NON_V3_NEW_MODEL")

analyse_performance <-
  algo_correlation_data %>%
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


algo_correlation_data %>%
  filter(Date <= date_filter) %>%
  # filter(
  #     Asset1 == 'XAG_USD',
  #     Asset2 == 'USD_JPY'
  # ) %>%
  filter(Asset1 %in%  asset1_filt )%>%
  filter(Asset2 %in% asset2_filt ) %>%
  mutate(
    # trade_col = eval(parse(text = trade_statment))
    trade_col = TRUE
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




