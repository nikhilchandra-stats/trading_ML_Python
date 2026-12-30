extract_Asset_price_col_and_cor <-
  function(return_data = portfolio_data_train,
           col_to_choose = "period_return_132_Price",
           asset1 = "AU200_AUD",
           asset2 = "NAS100_USD",
           cor_period = 250,
           lag_used = 132,
           pnorm_period = 250,
           run_cumulative_sum = TRUE
  ) {

    dat <-
      return_data %>%
      ungroup() %>%
      filter(Asset %in% c(asset1, asset2)) %>%
      group_by(Asset) %>%
      arrange(Date, .by_group = TRUE) %>%
      group_by(Asset) %>%
      mutate(
        col_to_analyse_cor :=
          lag(!!as.name(col_to_choose), lag_used)
      ) %>%
      group_by(Asset) %>%
      arrange(Date, .by_group = TRUE)


    if(run_cumulative_sum == TRUE) {
      dat <-
        dat %>%
        group_by(Asset) %>%
        mutate(
          col_to_analyse_cor =
            ifelse( is.na(col_to_analyse_cor), 0, col_to_analyse_cor )
        ) %>%
        mutate(
          col_to_analyse_cor =
            cumsum(col_to_analyse_cor)
        )
    }

    return_data_to_join_on <-
      return_data %>%
      ungroup() %>%
      filter(Asset %in% c(asset1, asset2)) %>%
      group_by(Asset) %>%
      arrange(Date, .by_group = TRUE) %>%
      dplyr::select(Date, Asset, !!as.name(col_to_choose) ) %>%
      mutate(
        Asset = paste0(Asset, "_returns")
      ) %>%
      pivot_wider(names_from = Asset,
                  values_from = !!as.name(col_to_choose) ) %>%
      mutate(
        across( where(is.numeric), ~ ifelse(is.na(.),0, .) )
      ) %>%
      mutate(
        !!as.name(glue::glue("combined_sum")) :=
          !!as.name( glue::glue("{asset1}_returns") ) +
          !!as.name( glue::glue("{asset2}_returns") )
      ) %>%
      dplyr::select(
        Date,
         Asset1_Return = !!as.name( glue::glue("{asset1}_returns") ),
        Asset2_Return = !!as.name( glue::glue("{asset2}_returns") ),
        combined_sum
      )

    dat <-
      dat %>%
      dplyr::select(Date, Asset, col_to_analyse_cor ) %>%
      pivot_wider(names_from = Asset,
                  values_from = col_to_analyse_cor ) %>%
      arrange(Date) %>%
      fill( c(!!as.name(asset1), !!as.name(asset2)), .direction = "down") %>%
      mutate(
        across(
          .cols = c(!!as.name(asset1), !!as.name(asset2)),
          .fns = ~slider::slide_dbl(.x = ., .f = ~ mean(.x, na.rm = T), .before =  cor_period)
        )
      ) %>%
      ungroup() %>%
      arrange(Date) %>%
      fill( c(!!as.name(asset1), !!as.name(asset2)), .direction = "down") %>%
      mutate(
        !!as.name(glue::glue("cor_{cor_period}")) :=
          slider::slide2_dbl(
            .x = !!as.name(asset1),
            .y = !!as.name(asset2),
            .f = ~ cor(.x, .y),
            .before =  cor_period
          ),
        across(
          .cols = c(!!as.name(asset2), !!as.name(asset1)),
          .fns = ~ ifelse(is.na(.), 0, .)
        )
      ) %>%
      dplyr::select(-!!as.name(asset2), -!!as.name(asset1)) %>%
      mutate(
        temp_mean =
          slider::slide_dbl(.x = !!as.name(glue::glue("cor_{cor_period}")),
                            .f = ~ mean(.x, na.rm = T),
                            .before = pnorm_period),
        temp_sd =
          slider::slide_dbl(.x = !!as.name(glue::glue("cor_{cor_period}")),
                            .f = ~ sd(.x, na.rm = T),
                            .before = pnorm_period),
        !!as.name(glue::glue("cor_{cor_period}_pnorm_{pnorm_period}")) :=
          pnorm(
            !!as.name(glue::glue("cor_{cor_period}")),
            temp_mean,
            temp_sd
          )

      ) %>%
      dplyr::select(-temp_mean, -temp_sd) %>%
      mutate(
        Asset1 = asset1,
        Asset2 = asset2
      ) %>%
      left_join(return_data_to_join_on)

    return(dat)

  }

get_all_cor_data_combined <-
  function(
    return_data = portfolio_data_train,
    assets_to_port =assets_to_port,
    col_for_use = 'period_return_132_Price',
    cor_period = 250,
    lag_used = 132,
    pnorm_period = 250,
    estimate_trades = FALSE,
    trade_statement = NULL,
    run_cumulative_sum = TRUE,
    current_time = now() %>% as_datetime()
  ) {

    all_cor_asset_statementes <-
      list()
    stored_names_for_dfr <-
      c()

    assets_to_port_tibble <-
      assets_to_port %>%
      map_dfr(
        ~ tibble(
          Asset1 = assets_to_port
        ) %>%
          mutate(
            Asset2 = .x
          )
      ) %>%
      distinct()

    test <- assets_to_port_tibble %>%
      mutate(
        xx = row_number()
      ) %>%
      pivot_wider(names_from = Asset2, values_from = xx)

    assets_to_rejoin <- test$Asset1

    test <- test %>% dplyr::select(-Asset1)

    test[lower.tri(test)] <- NA

    test <-
      tibble(Asset1 = assets_to_rejoin) %>%
      bind_cols(test) %>%
      pivot_longer(-c(Asset1), names_to = "Asset2", values_to = "remove_this") %>%
      filter(!is.na(remove_this)) %>%
      dplyr::select(-remove_this) %>%
      filter(Asset1 != Asset2)

    assets_to_port_tibble <- test

    rm(test)

    for (i in 1:dim(assets_to_port_tibble)[1] ) {

      variable_name <-
        glue::glue("{assets_to_port_tibble$Asset1[i]}_{assets_to_port_tibble$Asset2[i]}_cor_tibble")

      all_cor_asset_statementes[[i]] <-
        glue::glue(
          "{variable_name} <-
              extract_Asset_price_col_and_cor(
              return_data = return_data,
              col_to_choose = '{col_for_use}',
              asset1 = '{assets_to_port_tibble$Asset1[i]}',
              asset2 = '{assets_to_port_tibble$Asset2[i]}',
              cor_period = {cor_period},
              lag_used = {lag_used},
              pnorm_period = {pnorm_period},
              run_cumulative_sum = {run_cumulative_sum}
            )"
        )

      stored_names_for_dfr[i]  <- variable_name

    }

    eval_all_statements <-
      all_cor_asset_statementes %>%
      unlist() %>%
      paste(collapse = "\n")

    eval(parse(text = eval_all_statements))


    model_predicted_data <-
      stored_names_for_dfr %>%
      map(
        ~ eval(parse(text = .x))
      ) %>%
      reduce(bind_rows)

    rm_all_statment <-
      stored_names_for_dfr %>%
      paste(collapse = ', ')

    rm_all_statment <-
      glue::glue("rm({rm_all_statment})")

    eval(parse(text = rm_all_statment))

    gc()

    if(estimate_trades == TRUE & !is.null(trade_statement)) {

      model_predicted_data <-
        model_predicted_data %>%
        filter(Asset %in% assets_to_port) %>%
        group_by(Asset) %>%
        slice_max(Date)

      message(glue::glue("Check Algo Filtered and If Executed (model_predicted_data): {dim(model_predicted_data)[1]} \n"))

      max_date_pre_filt <-
        model_predicted_data %>% pull(Date) %>% max(na.rm = T)

      message(glue::glue("Check Max Date before trade statement Filter (model_predicted_data): {max_date_pre_filt} \n"))

      max_date_in_data <- floor_date(as_datetime(now(), tz = "Australia/Canberra"), "hour")

      trade_dates <-
        model_predicted_data %>%
        ungroup() %>%
        slice_max(Date)

      trade_dates<-
        trade_dates %>%
        mutate(
          trade_col =
            eval(parse(text = trade_statement))
        ) %>%
        ungroup() %>%
        filter(trade_col == TRUE) %>%
        distinct(Asset, Date)

      message(glue::glue("discovered Trades: {dim(trade_dates)[1]} \n"))

      message(glue::glue("Date in Data:{trade_dates$Date[1]} Date in Max: {max_date_in_data}"))

      current_prices_ask <-
        read_all_asset_data_intra_day(
          asset_list_oanda = assets_to_port,
          save_path_oanda_assets = "D://Asset Data/oanda_data/",
          read_csv_or_API = "API",
          time_frame = "H1",
          bid_or_ask = "ask",
          how_far_back = 2,
          start_date = as_date(today() - days(3))
        )%>%
        map_dfr(bind_rows) %>%
        group_by(Asset) %>%
        slice_max(Date) %>%
        ungroup()

      single_asset_model_trades_filt <-
        trade_dates %>%
        mutate(trade_col = "Long",
               stop_factor = stop_factor_var,
               profit_factor = profit_factor_var,
               periods_ahead = end_period,
               risk_dollar_value = risk_dollar_value_var,
               end_point_loss = end_point_loss,
               end_point_profit = end_point_profit
        ) %>%
        group_by(Asset) %>%
        slice_max(Date) %>%
        ungroup() %>%
        left_join(current_prices_ask %>%
                    group_by(Asset) %>%
                    slice_max(Date) %>%
                    ungroup() %>%
                    dplyr::select(-Date)) %>%
        filter(!is.na(Price)) %>%
        mutate(
          time_diff =
            abs(
              as.numeric(
                as_datetime(Date, tz = "Australia/Canberra") -
                  as_datetime(current_time, tz = "Australia/Canberra"),
                units = "mins"
              )
            ),
          date_check = max_date_in_data <= Date
        ) %>%
        group_by(Asset) %>%
        slice_min(time_diff) %>%
        ungroup()

      message(glue::glue("Trades Found Pre Filt {dim(single_asset_model_trades_filt)[1]}"))

      single_asset_model_trades_filt <-
        single_asset_model_trades_filt %>%
        # filter(time_diff <= 70 & date_check == TRUE) %>%
        filter(max_date_in_data <= Date)

      message(glue::glue("Trades Found {dim(single_asset_model_trades_filt)[1]}"))


      return(single_asset_model_trades_filt)

    }


    return(model_predicted_data)


  }


get_algo_cor_info <-
  function(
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
  ) {

    distinct_algos <-
      return_data %>%
      distinct(algo_name) %>%
      pull(algo_name)

    all_cor_asset_statementes <-
      list()
    stored_names_for_dfr <-
      c()

    algos_to_port_tibble <-
      distinct_algos %>%
      map_dfr(
        ~ tibble(
          Algo1 = distinct_algos
        ) %>%
          mutate(
            Algo2 = .x
          )
      ) %>%
      distinct()

    test <- algos_to_port_tibble %>%
      mutate(
        xx = row_number()
      ) %>%
      pivot_wider(names_from = Algo2, values_from = xx)

    algos_to_rejoin <- test$Algo1

    test <- test %>% dplyr::select(-Algo1)

    test[lower.tri(test)] <- NA

    test <-
      tibble(Algo1 = algos_to_rejoin) %>%
      bind_cols(test) %>%
      pivot_longer(-c(Algo1), names_to = "Algo2", values_to = "remove_this") %>%
      filter(!is.na(remove_this)) %>%
      dplyr::select(-remove_this) %>%
      filter(Algo1 != Algo2)

    algos_to_port_tibble <- test

    rm(test)

    all_result_data_for_cor_analysis <-
      return_data %>%
      mutate(
        Asset = algo_name
      ) %>%
      dplyr::select(-algo_name)

    for (i in 1:dim(algos_to_port_tibble)[1] ) {

      variable_name <-
        glue::glue("{algos_to_port_tibble$Algo1[i]}_{algos_to_port_tibble$Algo2[i]}_cor_tibble")

      all_cor_asset_statementes[[i]] <-
        glue::glue(
          "{variable_name} <-
              extract_Asset_price_col_and_cor(
              return_data = all_result_data_for_cor_analysis,
              col_to_choose = '{col_for_use}',
              asset1 = '{algos_to_port_tibble$Algo1[i]}',
              asset2 = '{algos_to_port_tibble$Algo2[i]}',
              cor_period = {cor_period},
              lag_used = {lag_used},
              pnorm_period = {pnorm_period},
              run_cumulative_sum = {run_cumulative_sum}
            )"
        )

      stored_names_for_dfr[i]  <- variable_name

    }

    eval_all_statements <-
      all_cor_asset_statementes %>%
      unlist() %>%
      paste(collapse = "\n")

    eval(parse(text = eval_all_statements))


    model_predicted_data <-
      stored_names_for_dfr %>%
      map(
        ~ eval(parse(text = .x))
      ) %>%
      reduce(bind_rows)

    rm_all_statment <-
      stored_names_for_dfr %>%
      paste(collapse = ', ')

    rm_all_statment <-
      glue::glue("rm({rm_all_statment})")

    eval(parse(text = rm_all_statment))

    gc()

    return(model_predicted_data)

  }


# 3 Asset Group Return Structure Functions --------------------------------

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
        Asset_Group = as.character(simulation_structure$asset_groups[1])
      ) %>%
      bind_rows(Returns_Group_2_summary %>%
                  ungroup() %>%
                  mutate(
                    Asset_Group = as.character(simulation_structure$asset_groups[2])
                  )
      )%>%
      bind_rows(Returns_Group_3_summary %>%
                  ungroup() %>%
                  mutate(
                    Asset_Group = as.character(simulation_structure$asset_groups[3])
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
        Asset_Group = as.character(simulation_structure$asset_groups[1])
      ) %>%
      bind_rows(Returns_Group_2 %>%
                  ungroup() %>%
                  mutate(
                    Asset_Group = as.character(simulation_structure$asset_groups[2])
                  )
      )%>%
      bind_rows(Returns_Group_3 %>%
                  ungroup() %>%
                  mutate(
                    Asset_Group = as.character(simulation_structure$asset_groups[3])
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


#' get_3_Asset_Parameter_Groups
#'
#' @param return_structure_db
#' @param Currency_Group_Assets
#' @param Equity_Group_Assets
#' @param Commod_Group_Assets
#'
#' @return
#' @export
#'
#' @examples
get_3_Asset_Parameter_Groups <-
  function(
    return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
    raw_data_provided = NULL,
    Currency_Group_Assets = "USD_CAD,USD_JPY,USD_MXN,USD_CHF",
    Equity_Group_Assets = "JP225_USD,NAS100_USD,DE30_EUR",
    Commod_Group_Assets = "XAU_USD,XAU_EUR"
  ) {


    if(!is.null(raw_data_provided)) {

      parameter_groups <-
        raw_data_provided %>%
        ungroup() %>%
        distinct(
          sim_id,
          volatility_factor_stop,
          volatility_factor_profit,
          running_volatility_period_max,
          running_volatility_period_mean,
          Asset_Group
        ) %>%
        rename(
          Group = Asset_Group
        )

    } else {
      db_con <- connect_db(return_structure_db)

      parameter_groups <-
        DBI::dbGetQuery(db_con,
                        statement = "SELECT DISTINCT sim_id, volatility_factor_stop, volatility_factor_profit, running_volatility_period_max, running_volatility_period_mean, [Asset_Group]
                              FROM Asset_Return_Structure_Sim") %>%
        rename(
          Group = Asset_Group
        )

      DBI::dbDisconnect(db_con)

    }

    distinct_group_index <-
      parameter_groups %>%
      distinct(Group) %>%
      mutate(
        Asset_Group =
          case_when(
            Group == Currency_Group_Assets ~ "Currency_Group",
            Group == Equity_Group_Assets ~ "Global_Equity_Group",
            Group == Commod_Group_Assets ~ "Commod_Group"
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

    rm(db_con, parameter_groups_wide_run_vol_mean,
       parameter_groups_wide_run_vol_max, parameter_groups_wide_vol_profit,
       distinct_group_index, parameter_groups)

    return(parameter_groups_wide_all)

  }


Get_3_Asset_Summary_Simulations <-
  function(
    parameter_groups_wide_all = parameter_groups_wide_all,
    return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
    return_col_of_interest = "period_return_200_Price",
    num_of_sims = 2000,
    sampled_sims = 25,
    returns_sampled = 10000,
    create_new_table = FALSE
  ) {

    for (i in 1:num_of_sims) {

      tictoc::tic()

      random_sims_to_choose <-
        parameter_groups_wide_all %>%
        pull(sim_id) %>%
        sample(sampled_sims) %>%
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
        slice_sample(n = returns_sampled) %>%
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
          Final_Return_Cumulative = slider::slide_sum(!!as.name(return_col_of_interest), before = Inf, complete = FALSE, na_rm = TRUE)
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
          XX13 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 25),
          XX14 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 3750),
          XX15 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 250),
          XX16 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 350),
          XX17 = Final_Return_Cumulative - lag(Final_Return_Cumulative, 450)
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
          min13 = min(XX13, na.rm = T),
          min14 = min(XX14, na.rm = T),
          min15 = min(XX15, na.rm = T),
          min16 = min(XX16, na.rm = T),
          min17 = min(XX17, na.rm = T)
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

      TEMP_LOOP <-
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
        left_join(worst_down_turn_analysis) %>%
        left_join(parameter_groups_wide_all)

      db_con <- connect_db(return_structure_db)

      if(create_new_table == TRUE & i == 1) {
        create_new_table = FALSE
        write_table_sql_lite(conn = db_con,
                             .data = TEMP_LOOP,
                             table_name = "return_structure_db_Summary_Sims")
      } else {
        append_table_sql_lite(conn = db_con,
                              .data = TEMP_LOOP,
                              table_name = "return_structure_db_Summary_Sims")
      }

      DBI::dbDisconnect(db_con)
      rm(db_con, TEMP_LOOP)

      tictoc::toc()

    }

  }


Get_3_Asset_Summ_FROM_SIMS <-
  function(
    return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
    minimum_ratio_for_upload = 2.5,
    minimum_return_for_upload = 6000
  ) {


    db_con <- connect_db(return_structure_db)

    All_Sim_Data <-
      DBI::dbGetQuery(conn = db_con, statement = "SELECT * FROM return_structure_db_Summary_Sims")

    DBI::dbDisconnect(db_con)
    rm(db_con)

    All_Sim_Data_Analysis <-
      All_Sim_Data %>%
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
      ) %>%
      filter(
        Ratio_Mean > minimum_ratio_for_upload
      )

    return(All_Sim_Data_Analysis)
  }

Get_3_Asset_Summ_LM_Pred_with_Upld <-
  function(
    parameter_groups_wide_all = parameter_groups_wide_all,
    return_structure_db = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_Sim.db",
    start_prof_stop_index = 1,
    end_prof_stop_index = 10,
    start_RUNNING_VOL_MAX_index = 20,
    end_RUNNING_VOL_MAX_index = 500,
    RUNNING_VOL_MAX_SEQ_INCRE = 100,
    upload_db_path = "C:/Users/Nikhil Chandra/Documents/trade_data//Asset_Return_Structure_LM_PARAM_SIM.db",
    upload_create_new_table = TRUE,
    minimum_ratio_for_upload = 2.5,
    minimum_return_for_upload = 6000
  ) {


    db_con <- connect_db(return_structure_db)

    All_Sim_Data <-
      DBI::dbGetQuery(conn = db_con, statement = "SELECT * FROM return_structure_db_Summary_Sims")

    DBI::dbDisconnect(db_con)
    rm(db_con)

    All_Sim_Data_Analysis <-
      All_Sim_Data %>%
      group_by(sim_id) %>%
      mutate(
        Ratio_Raw = abs(Returns_Total/worst_downturn)
      ) %>%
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
        worst_downturn_25 = quantile(worst_downturn, 0.25 ,na.rm = T),

        Ratio_Mean = mean(Ratio_Raw, na.rm = T),
        Ratio_Mean_25 = quantile(Ratio_Raw, 0.25 ,na.rm = T)
      ) %>%
      filter(
        Ratio_Mean > minimum_ratio_for_upload
      )

    reg_data <-
      All_Sim_Data %>%
      left_join(parameter_groups_wide_all) %>%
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
      unlist() %>%
      as.character() %>%
      unique()

    gc()

    lm_form_returns <-
      create_lm_formula(dependant = "Returns_Total", independant = reg_vars)

    LM_model_returns <- lm(data = reg_data %>% filter(!!as.name("Returns_Total") != 0),
                           formula = lm_form_returns)

    summary(LM_model_returns)

    lm_form_downturn <-
      create_lm_formula(dependant = "worst_downturn", independant = reg_vars)

    LM_model_downturn <- lm(data = reg_data %>% filter(!!as.name("worst_downturn") != 0),
                            formula = lm_form_downturn)

    summary(LM_model_downturn)


    stop_prof_vars <-
      reg_vars %>%
      keep(~str_detect(.x, "profit|stop") & !str_detect(.x, "_2"))

    max_variance_vars <-
      reg_vars %>%
      keep(~str_detect(.x, "running_volatility_") & !str_detect(.x, "_2"))


    Data_to_Use_LM_On_STOP_PROF <-
      seq(start_prof_stop_index, end_prof_stop_index, 1) %>%
      map_dfr( ~
                 tibble( !!as.name(stop_prof_vars[1]) := seq(start_prof_stop_index, end_prof_stop_index, 1)) %>%
                 mutate(!!as.name(stop_prof_vars[2]) := .x)
      )

    for (i in 3:length(stop_prof_vars)) {


      Data_to_Use_LM_On_STOP_PROF <-
        seq(start_prof_stop_index, end_prof_stop_index, 1) %>%
        map_dfr( ~
                   Data_to_Use_LM_On_STOP_PROF %>%
                   mutate(!!as.name(stop_prof_vars[i]) := .x)
        )


    }

    Data_to_Use_LM_On_STOP_PROF <-
      Data_to_Use_LM_On_STOP_PROF %>%
      mutate(
        volatility_factor_stop_Global_Equity_Group_2 = volatility_factor_stop_Global_Equity_Group^2,
        volatility_factor_profit_Global_Equity_Group_2 = volatility_factor_profit_Global_Equity_Group^2,

        volatility_factor_stop_Currency_Group_2 = volatility_factor_stop_Currency_Group^2,
        volatility_factor_profit_Currency_Group_2 = volatility_factor_profit_Currency_Group^2,

        volatility_factor_stop_Commod_Group_2 = volatility_factor_stop_Commod_Group^2,
        volatility_factor_profit_Commod_Group_2 = volatility_factor_profit_Commod_Group^2
      ) %>%
      filter(
        volatility_factor_stop_Global_Equity_Group <  volatility_factor_profit_Global_Equity_Group,
        volatility_factor_stop_Currency_Group <  volatility_factor_profit_Currency_Group,
        volatility_factor_stop_Commod_Group <  volatility_factor_profit_Commod_Group
      )


    Data_to_Use_LM_On_RUNNING_VOL_MAX <-
      seq(start_RUNNING_VOL_MAX_index, end_RUNNING_VOL_MAX_index, RUNNING_VOL_MAX_SEQ_INCRE) %>%
      map_dfr( ~
                 tibble( !!as.name(max_variance_vars[1]) := seq(start_RUNNING_VOL_MAX_index, end_RUNNING_VOL_MAX_index, RUNNING_VOL_MAX_SEQ_INCRE)) %>%
                 mutate(!!as.name(max_variance_vars[2]) := .x)
      )

    for (i in 3:length(max_variance_vars)) {

      Data_to_Use_LM_On_RUNNING_VOL_MAX <-
        seq(start_RUNNING_VOL_MAX_index, end_RUNNING_VOL_MAX_index, RUNNING_VOL_MAX_SEQ_INCRE) %>%
        map_dfr( ~
                   Data_to_Use_LM_On_RUNNING_VOL_MAX %>%
                   mutate(!!as.name(max_variance_vars[i]) := .x)
        )

    }

    Data_to_Use_LM_On_RUNNING_VOL_MAX <-
      Data_to_Use_LM_On_RUNNING_VOL_MAX %>%
      mutate(
        running_volatility_period_max_Global_Equity_Group_2 = running_volatility_period_max_Global_Equity_Group^2,
        running_volatility_period_mean_Global_Equity_Group_2 = running_volatility_period_mean_Global_Equity_Group^2,

        running_volatility_period_max_Currency_Group_2 = running_volatility_period_max_Currency_Group^2,
        running_volatility_period_mean_Currency_Group_2 = running_volatility_period_mean_Currency_Group^2,

        running_volatility_period_max_Commod_Group_2 = running_volatility_period_max_Commod_Group^2,
        running_volatility_period_mean_Commod_Group_2 = running_volatility_period_mean_Commod_Group^2
      )

    for (i in 1:dim(Data_to_Use_LM_On_RUNNING_VOL_MAX)[1] ) {

      All_Params_TEmp_Reg <-
        Data_to_Use_LM_On_STOP_PROF %>%
        bind_cols(Data_to_Use_LM_On_RUNNING_VOL_MAX[i,])

      predicted_values_return <-
        predict(object = LM_model_returns, newdata = All_Params_TEmp_Reg, interval = "confidence", level = 0.99) %>%
        as_tibble()

      predcited_values <-
        All_Params_TEmp_Reg %>%
        mutate(
          predicted_return = predicted_values_return$fit %>% as.numeric(),
          predicted_return_low = predicted_values_return$lwr %>% as.numeric(),
          predicted_return_upper = predicted_values_return$upr %>% as.numeric()
        )

      rm(predicted_values_return)

      predicted_values_downturn <-
        predict(object = LM_model_downturn, newdata = All_Params_TEmp_Reg, interval = "confidence", level = 0.99) %>%
        as_tibble()

      predcited_values <-
        predcited_values %>%
        mutate(
          predicted_downturn = predicted_values_downturn$fit %>% as.numeric(),
          predicted_downturn_low = predicted_values_downturn$lwr %>% as.numeric(),
          predicted_downturn_upper = predicted_values_downturn$upr %>% as.numeric(),
          Ratio_Value = abs(predicted_return/predicted_downturn)
        ) %>%
        filter(
          predicted_return >= minimum_return_for_upload,
          Ratio_Value >=minimum_ratio_for_upload,
          volatility_factor_stop_Global_Equity_Group <  volatility_factor_profit_Global_Equity_Group,
          volatility_factor_stop_Currency_Group <  volatility_factor_profit_Currency_Group,
          volatility_factor_stop_Commod_Group <  volatility_factor_profit_Commod_Group
        )

      message(glue::glue("Dimensions = {dim(predcited_values)[1]} "))

      upload_db_path_con <- connect_db(upload_db_path)
      if(i == 1 & upload_create_new_table == TRUE) {
        message("Writing Table")
        write_table_sql_lite(.data = predcited_values,
                             table_name = "Asset_Return_Structure_LM_PARAM_SIM",
                             conn = upload_db_path_con,
                             overwrite_true = TRUE)
      } else {
        append_table_sql_lite(.data = predcited_values,
                              table_name = "Asset_Return_Structure_LM_PARAM_SIM",
                              conn = upload_db_path_con)
      }

      DBI::dbDisconnect(upload_db_path_con)
      rm(upload_db_path_con)
      rm(predcited_values, predicted_values_downturn, predicted_values_return)

    }



  }


# 3 Asset Group Dynamic Stop Prof Regression Functions --------------------

#' portfolio_LM_state_space
#'
#' @param portfolio_data
#' @param state_space_col
#' @param required_lag
#' @param roll_period_state_space
#'
#' @returns
#' @export
#'
#' @examples
Get_3_Asset_state_space <-
  function(
    portfolio_data = Data_to_Estimate_Reg_SUM_MAP %>% dplyr::select(-sim_id),
    state_space_col = "Reg_Value_Cumulative",
    required_lag = 0,
    roll_period_state_space = end_period
  ) {

    state_space_col_var <- state_space_col
    state_space_statement_1 <-
      seq(-6,0,0.25) %>%
      map(
        ~ glue::glue("state_space_neg_{state_space_col_var}_{abs(.x)} =
                     case_when(
                     state_space_var >= state_space_mean + state_space_sd*({.x}) &
                     state_space_var < state_space_mean + state_space_sd*({.x + 0.25}) ~ 1,
                     TRUE ~ 0
                     )")
      ) %>%
      unlist() %>%
      as.character()

    state_space_statement_min <-
      glue::glue("state_space_neg_{state_space_col_var}_7 =
                     case_when(
                     state_space_var < state_space_mean - state_space_sd*6 ~ 1,
                     TRUE ~ 0
                     )"
      )

    state_space_statement_2 <-
      seq(0.25,6,0.25) %>%
      map(
        ~ glue::glue("
        state_space_pos_{state_space_col_var}_{abs(.x)} =
        case_when(
                  state_space_var < state_space_mean + state_space_sd*({.x + 0.25}) &
                  state_space_var >= state_space_mean + state_space_sd*({.x}) ~ 1,
                  TRUE ~ 0
                     )")
      ) %>%
      unlist() %>%
      as.character()

    state_space_statement_max <-
      glue::glue("state_space_pos_{state_space_col_var}_7 =
                 case_when(state_space_var >= state_space_mean + state_space_sd*6.25 ~ 1,
                 TRUE ~ 0)")

    state_space_all <-
      c(state_space_statement_min, state_space_statement_1, state_space_statement_2, state_space_statement_max) %>%
      paste(collapse = ",")


    case_when_statement <-
      glue::glue("state_space_data %>% mutate( {state_space_all} )")

    state_space_data <-
      portfolio_data %>%
      ungroup() %>%
      group_by(
        volatility_factor_stop_Currency_Group,
        volatility_factor_stop_Global_Equity_Group,
        volatility_factor_stop_Commod_Group,
        volatility_factor_profit_Currency_Group,
        volatility_factor_profit_Global_Equity_Group,
        volatility_factor_profit_Commod_Group,
        running_volatility_period_max_Currency_Group,
        running_volatility_period_max_Global_Equity_Group,
        running_volatility_period_max_Commod_Group,
        running_volatility_period_mean_Currency_Group,
        running_volatility_period_mean_Global_Equity_Group,
        running_volatility_period_mean_Commod_Group
      ) %>%
      arrange(Date, .by_group = TRUE) %>%
      group_by(
        volatility_factor_stop_Currency_Group,
        volatility_factor_stop_Global_Equity_Group,
        volatility_factor_stop_Commod_Group,
        volatility_factor_profit_Currency_Group,
        volatility_factor_profit_Global_Equity_Group,
        volatility_factor_profit_Commod_Group,
        running_volatility_period_max_Currency_Group,
        running_volatility_period_max_Global_Equity_Group,
        running_volatility_period_max_Commod_Group,
        running_volatility_period_mean_Currency_Group,
        running_volatility_period_mean_Global_Equity_Group,
        running_volatility_period_mean_Commod_Group
      ) %>%
      mutate(
        state_space_var = !!as.name(state_space_col_var),
        # ifelse(
        #   required_lag != 0,
        #   lag(!!as.name(state_space_col_var), required_lag + 1),
        #   !!as.name(state_space_col_var)
        # ),
        state_space_mean =
          slider::slide_dbl(.x = state_space_var, .f = ~ mean(.x, na.rm = T), .before = roll_period_state_space),
        state_space_sd =
          slider::slide_dbl(.x = state_space_var, .f = ~ sd(.x, na.rm = T), .before = roll_period_state_space)
      ) %>%
      ungroup() %>%
      dplyr::select(Date,
                    volatility_factor_stop_Currency_Group,
                    volatility_factor_stop_Global_Equity_Group,
                    volatility_factor_stop_Commod_Group,
                    volatility_factor_profit_Currency_Group,
                    volatility_factor_profit_Global_Equity_Group,
                    volatility_factor_profit_Commod_Group,
                    running_volatility_period_max_Currency_Group,
                    running_volatility_period_max_Global_Equity_Group,
                    running_volatility_period_max_Commod_Group,
                    running_volatility_period_mean_Currency_Group,
                    running_volatility_period_mean_Global_Equity_Group,
                    running_volatility_period_mean_Commod_Group,
                    state_space_var, state_space_mean, state_space_sd)

    state_space_data <- eval(parse(text = case_when_statement))
    state_space_data_wide <-
      state_space_data %>%
      filter(!is.na(state_space_var)) %>%
      dplyr::select(-state_space_var, -state_space_mean, -state_space_sd)

    new_names <-
      names(state_space_data_wide) %>%
      keep(~str_detect(.x, "state_space")) %>%
      unlist() %>%
      map(~str_remove_all(.x, "\\.")) %>%
      unlist()

    new_names <- c("Date",
                   "volatility_factor_stop_Currency_Group",
                   "volatility_factor_stop_Global_Equity_Group",
                   "volatility_factor_stop_Commod_Group",
                   "volatility_factor_profit_Currency_Group",
                   "volatility_factor_profit_Global_Equity_Group",
                   "volatility_factor_profit_Commod_Group",
                   "running_volatility_period_max_Currency_Group",
                   "running_volatility_period_max_Global_Equity_Group",
                   "running_volatility_period_max_Commod_Group",
                   "running_volatility_period_mean_Currency_Group",
                   "running_volatility_period_mean_Global_Equity_Group",
                   "running_volatility_period_mean_Commod_Group",
                   new_names)

    names(state_space_data_wide) <- new_names

    total_state_space <-
      names(state_space_data_wide) %>%
      keep(~str_detect(.x, "state_space")) %>%
      unlist() %>%
      length()

    rolling_col_statements_100 <-
      names(state_space_data_wide) %>%
      keep(~str_detect(.x, "state_space")) %>%
      map(
        ~ glue::glue("{.x}_rolling_100 = slider::slide_dbl({.x}, ~sum(.x, na.rm = TRUE)/total_state_space, .before = 100)")
      ) %>%
      unlist() %>%
      paste(collapse = ",")

    rolling_mutate_statement <-
      glue::glue("state_space_data_wide %>% mutate({rolling_col_statements_100})")

    state_space_data_wide_rolling <-
      eval(parse(text = rolling_mutate_statement))

    rm(state_space_data, state_space_data_wide)
    gc()

    return(state_space_data_wide_rolling)


  }


Get_3_Asset_brownian_checks <-
  function(
    portfolio_data = portfolio_data_train,
    brownian_period = 100,
    col_to_use = c("Reg_Value_Diff"),
    lag_period_to_use = 0
  ) {

    mutate_statement <-
      col_to_use %>%
      map(
        ~
          c(
            glue::glue("brownian_col_check_{.x}_{brownian_period} = slider::slide_sum(x = lag({.x}, {lag_period_to_use + 1}), before = {brownian_period}, na_rm = TRUE)"),
            glue::glue("brownian_col_mean_{.x}_{brownian_period} = slider::slide_dbl(.x = lag({.x}, {lag_period_to_use + 1}), .f = ~ mean(.x, na.rm = T) , .before = {brownian_period})"),
            glue::glue("brownian_col_sd_{.x}_{brownian_period} = slider::slide_dbl(.x = lag({.x}, {lag_period_to_use + 1}), .f = ~ sd(.x, na.rm = T) , .before = {brownian_period})"),
            glue::glue("brownian_percentile_95_{.x}_{brownian_period} = lag(brownian_col_mean_{.x}_{brownian_period}, {brownian_period} ) + 1.96*lag(brownian_col_sd_{.x}_{brownian_period}, {brownian_period})*{brownian_period}"),
            glue::glue("brownian_percentile_95_position_{.x}_{brownian_period} = brownian_col_check_{.x}_{brownian_period}/brownian_percentile_95_{.x}_{brownian_period}"),

            #Delete if too heavy
            glue::glue("brownian_col_cumul_mean_{.x}_{brownian_period} = slider::slide_dbl(.x = brownian_col_check_{.x}_{brownian_period}, .f = ~ mean(.x, na.rm = T) , .before = {brownian_period})"),
            glue::glue("brownian_col_cumul_sd_{.x}_{brownian_period} = slider::slide_dbl(.x = brownian_col_check_{.x}_{brownian_period}, .f = ~ sd(.x, na.rm = T) , .before = {brownian_period})"),
            glue::glue("brownian_cumul_percentile_95_{.x}_{brownian_period} = lag(brownian_col_cumul_mean_{.x}_{brownian_period}, {brownian_period} ) + 1.96*lag(brownian_col_cumul_sd_{.x}_{brownian_period}, {brownian_period})*{brownian_period}"),
            glue::glue("brownian_percentile_cumul_95_position_{.x}_{brownian_period} = brownian_col_check_{.x}_{brownian_period}/brownian_cumul_percentile_95_{.x}_{brownian_period}")
          )
      ) %>%
      unlist() %>%
      paste(collapse = ", ")

    eval_complete_statement <-
      glue::glue("portfolio_data %>%
                  group_by(
                   volatility_factor_stop_Currency_Group,
                   volatility_factor_stop_Global_Equity_Group,
                   volatility_factor_stop_Commod_Group,
                   volatility_factor_profit_Currency_Group,
                   volatility_factor_profit_Global_Equity_Group,
                   volatility_factor_profit_Commod_Group,
                   running_volatility_period_max_Currency_Group,
                   running_volatility_period_max_Global_Equity_Group,
                   running_volatility_period_max_Commod_Group,
                   running_volatility_period_mean_Currency_Group,
                   running_volatility_period_mean_Global_Equity_Group,
                   running_volatility_period_mean_Commod_Group
                  ) %>%
                  arrange(Date, .by_group = TRUE) %>%
                  group_by(
                   volatility_factor_stop_Currency_Group,
                   volatility_factor_stop_Global_Equity_Group,
                   volatility_factor_stop_Commod_Group,
                   volatility_factor_profit_Currency_Group,
                   volatility_factor_profit_Global_Equity_Group,
                   volatility_factor_profit_Commod_Group,
                   running_volatility_period_max_Currency_Group,
                   running_volatility_period_max_Global_Equity_Group,
                   running_volatility_period_max_Commod_Group,
                   running_volatility_period_mean_Currency_Group,
                   running_volatility_period_mean_Global_Equity_Group,
                   running_volatility_period_mean_Commod_Group
                  ) %>%
                  mutate(
                    {mutate_statement}
                  ) %>%
                 ungroup()")

    brownian_sums <- eval(parse(text = eval_complete_statement))

    brownian_sums <-
      brownian_sums %>%
      ungroup() %>%
      dplyr::select(Date,
                    volatility_factor_stop_Currency_Group,
                    volatility_factor_stop_Global_Equity_Group,
                    volatility_factor_stop_Commod_Group,
                    volatility_factor_profit_Currency_Group,
                    volatility_factor_profit_Global_Equity_Group,
                    volatility_factor_profit_Commod_Group,
                    running_volatility_period_max_Currency_Group,
                    running_volatility_period_max_Global_Equity_Group,
                    running_volatility_period_max_Commod_Group,
                    running_volatility_period_mean_Currency_Group,
                    running_volatility_period_mean_Global_Equity_Group,
                    running_volatility_period_mean_Commod_Group,
                    contains("brownian_"))

    return(brownian_sums)

  }

dynamic_stop_prof_reg_price_based_fast <-
  function(
    Indices_Metals_Bonds = Indices_Metals_Bonds,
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
    training_date =  "2020-05-20 12:00:00 AEDT",
    currency_conversion = currency_conversion,
    asset_infor = asset_infor
  ) {

    Temp_Reg_Data <-
      list(Indices_Metals_Bonds[[1]], Indices_Metals_Bonds[[1]])

    Currency_Group_Assets = paste(asset_group_1, collapse = ",")
    Equity_Group_Assets = paste(asset_group_2, collapse = ",")
    Commod_Group_Assets = paste(asset_group_3, collapse = ",")

    tictoc::tic()
    Data_to_Estimate_Reg_MAP <-
      complete_param_list %>%
      map(
        ~
          get_3Group_Return_Structure(
            Indices_Metals_Bonds = Temp_Reg_Data,
            asset_group_1 = currency_group_1,
            asset_group_2 = equity_group_2,
            asset_group_3 = commod_group_3,
            periods_wanted_vec = periods_wanted_vec,
            risk_dollar_value_vec = risk_dollar_value_vec,
            volatility_factor_stop_vec = .x[[1]],
            volatility_factor_profit_vec = .x[[2]],
            profit_multiple_vec = c(1,1,1),
            running_volatility_period_max_vec = .x[[3]],
            running_volatility_period_mean_vec = .x[[4]],
            currency_conversion = currency_conversion,
            asset_infor = asset_infor
          ) %>%
          pluck("all_returns_summary") %>%
          ungroup() %>%
          dplyr::select(Date,
                        volatility_factor_stop,
                        volatility_factor_profit,
                        running_volatility_period_max,
                        running_volatility_period_mean,
                        period_return_2_Price,
                        Asset_Group)
      )

    XX_Rand <- c("A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P")

    param_seperation_all <-
      Data_to_Estimate_Reg_MAP %>%
      map(
        ~
          get_3_Asset_Parameter_Groups(
            return_structure_db = NULL,
            raw_data_provided = .x %>%
              mutate(sim_id = XX_Rand %>% sample( 4) %>% paste(collapse = "")),
            Currency_Group_Assets = Currency_Group_Assets,
            Equity_Group_Assets = Equity_Group_Assets,
            Commod_Group_Assets = Commod_Group_Assets
          )
      )


    Data_to_Estimate_Reg_MAP_PARAM <- list()
    for (i in 1:length(Data_to_Estimate_Reg_MAP)) {
      Data_to_Estimate_Reg_MAP_PARAM[[i]] <-
        list(
          Data_to_Estimate_Reg_MAP[[i]],
          param_seperation_all[[i]]
        )
    }

    Data_to_Estimate_Reg_SUM_MAP <-
      Data_to_Estimate_Reg_MAP_PARAM %>%
      map_dfr(
        ~
          .x[[1]] %>%
          ungroup() %>%
          dplyr::select(Date,
                        period_return_2_Price) %>%
          arrange(Date) %>%
          group_by(Date) %>%
          summarise(
            Reg_Value_Diff = sum(period_return_2_Price, na.rm = T)
          ) %>%
          arrange(Date) %>%
          mutate(
            Reg_Value_Cumulative = cumsum(Reg_Value_Diff)
          ) %>%
          mutate(
            across(.cols = c(Reg_Value_Diff, Reg_Value_Cumulative),
                   .fns = ~ lag(.,forced_independant_lag))
          ) %>%
          bind_cols(.x[[2]]) %>%
          dplyr::select(-sim_id)
      ) %>%
      ungroup()

    State_Space <-
      Data_to_Estimate_Reg_SUM_MAP %>%
      ungroup() %>%
      Get_3_Asset_state_space(
        state_space_col = "Reg_Value_Cumulative",
        required_lag = 0,
        roll_period_state_space = 200
      ) %>%
      ungroup()

    Brownian_Motion <-
      # Brownian_Periods %>%
      c(100,200) %>%
      map(
        ~
          Data_to_Estimate_Reg_SUM_MAP %>%
          ungroup() %>%
          Get_3_Asset_brownian_checks(
            brownian_period = .x,
            col_to_use = c("Reg_Value_Diff"),
            lag_period_to_use = 0
          ) %>%
          ungroup()
      ) %>%
      reduce(left_join)


    tictoc::toc()

    cor_data <-
      Data_to_Estimate_Reg_MAP %>%
      map(
        ~ .x %>%
          filter(Asset_Group == Currency_Group_Assets) %>%
          dplyr::select(Date, period_return_2_Price) %>%
          mutate(
            Currency_Price = lag(period_return_2_Price, forced_independant_lag),
            Currency_Price_MA_50 = slider::slide_dbl(.x = Currency_Price, .f = ~ mean(.x,na.rm = T), .before = 50),
            Currency_Price_MA_100 = slider::slide_dbl(.x = Currency_Price, .f = ~ mean(.x,na.rm = T), .before = 100),
            Currency_Price_MA_200 = slider::slide_dbl(.x = Currency_Price, .f = ~ mean(.x,na.rm = T), .before = 200),
            Currency_Price_MA_300 = slider::slide_dbl(.x = Currency_Price, .f = ~ mean(.x,na.rm = T), .before = 300),
            Currency_Price = ifelse(is.na(Currency_Price), 0, Currency_Price)
          ) %>%
          dplyr::select(-period_return_2_Price) %>%
          arrange(Date) %>%
          mutate(
            Currency_Price = cumsum(Currency_Price)
          ) %>%
          left_join(
            .x %>%
              filter(Asset_Group == Equity_Group_Assets) %>%
              dplyr::select(Date, period_return_2_Price) %>%
              mutate(
                Equity_Price = lag(period_return_2_Price, forced_independant_lag),
                Equity_Price_MA_50 = slider::slide_dbl(.x = Equity_Price, .f = ~ mean(.x,na.rm = T), .before = 50),
                Equity_Price_MA_100 = slider::slide_dbl(.x = Equity_Price, .f = ~ mean(.x,na.rm = T), .before = 100),
                Equity_Price_MA_200 = slider::slide_dbl(.x = Equity_Price, .f = ~ mean(.x,na.rm = T), .before = 200),
                Equity_Price_MA_300 = slider::slide_dbl(.x = Equity_Price, .f = ~ mean(.x,na.rm = T), .before = 300),
                Equity_Price = ifelse(is.na(Equity_Price), 0, Equity_Price)
              ) %>%
              dplyr::select(-period_return_2_Price) %>%
              arrange(Date) %>%
              mutate(
                Equity_Price = cumsum(Equity_Price)
              )
          ) %>%
          left_join(
            .x %>%
              filter(Asset_Group == Commod_Group_Assets) %>%
              dplyr::select(Date, period_return_2_Price) %>%
              mutate(
                Commod_Price = lag(period_return_2_Price, forced_independant_lag),
                Commod_Price_MA_50 = slider::slide_dbl(.x = Commod_Price, .f = ~ mean(.x,na.rm = T), .before = 50),
                Commod_Price_MA_100 = slider::slide_dbl(.x = Commod_Price, .f = ~ mean(.x,na.rm = T), .before = 100),
                Commod_Price_MA_200 = slider::slide_dbl(.x = Commod_Price, .f = ~ mean(.x,na.rm = T), .before = 200),
                Commod_Price_MA_300 = slider::slide_dbl(.x = Commod_Price, .f = ~ mean(.x,na.rm = T), .before = 300),
                Commod_Price = ifelse(is.na(Commod_Price), 0, Commod_Price)
              ) %>%
              dplyr::select(-period_return_2_Price) %>%
              arrange(Date) %>%
              mutate(
                Commod_Price = cumsum(Commod_Price)
              )
          ) %>%
          mutate(
            across(.cols = where(is.numeric), ~ ifelse(is.na(.), 0, .))
          ) %>%
          mutate(
            !!as.name(glue::glue("Cor_Currency_Equity_{cor_period[1]}")) :=
              slider::slide2_dbl(.x = Currency_Price,
                                 .y = Equity_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[1]),
            !!as.name(glue::glue("Cor_Currency_Commod_{cor_period[1]}")) :=
              slider::slide2_dbl(.x = Currency_Price,
                                 .y = Commod_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[1]),
            !!as.name(glue::glue("Cor_Equity_Commod_{cor_period[1]}")) :=
              slider::slide2_dbl(.x = Equity_Price,
                                 .y = Commod_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[1]),

            !!as.name(glue::glue("Cor_Currency_Equity_{cor_period[2]}")) :=
              slider::slide2_dbl(.x = Currency_Price,
                                 .y = Equity_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[2]),
            !!as.name(glue::glue("Cor_Currency_Commod_{cor_period[2]}")) :=
              slider::slide2_dbl(.x = Currency_Price,
                                 .y = Commod_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[2]),
            !!as.name(glue::glue("Cor_Equity_Commod_{cor_period[2]}")) :=
              slider::slide2_dbl(.x = Equity_Price,
                                 .y = Commod_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[2]),

            !!as.name(glue::glue("Cor_Currency_Equity_{cor_period[3]}")) :=
              slider::slide2_dbl(.x = Currency_Price,
                                 .y = Equity_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[3]),
            !!as.name(glue::glue("Cor_Currency_Commod_{cor_period[3]}")) :=
              slider::slide2_dbl(.x = Currency_Price,
                                 .y = Commod_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[3]),
            !!as.name(glue::glue("Cor_Equity_Commod_{cor_period[3]}")) :=
              slider::slide2_dbl(.x = Equity_Price,
                                 .y = Commod_Price,
                                 .f = ~ cor(.x, .y),
                                 .before = cor_period[3])
          )
      )

    cor_data_with_params <- list()
    for (i in 1:length(cor_data)) {
      cor_data_with_params[[i]] <-
        list(
          cor_data[[i]] %>%
            dplyr::select(Date, contains("Cor_"), contains("MA_")),
          param_seperation_all[[i]] %>% dplyr::select(-sim_id)
        )

    }

    cor_data_with_params <-
      cor_data_with_params %>%
      map_dfr(
        ~ .x[[1]] %>%
          bind_cols(.x[[2]])
      )

    complete_indepandant_dfr <-
      Data_to_Estimate_Reg_SUM_MAP %>%
      left_join(Brownian_Motion) %>%
      left_join(State_Space) %>%
      left_join(cor_data_with_params) %>%
      group_by(
        volatility_factor_stop_Currency_Group,
        volatility_factor_stop_Global_Equity_Group,
        volatility_factor_stop_Commod_Group,
        volatility_factor_profit_Currency_Group,
        volatility_factor_profit_Global_Equity_Group,
        volatility_factor_profit_Commod_Group,
        running_volatility_period_max_Currency_Group,
        running_volatility_period_max_Global_Equity_Group,
        running_volatility_period_max_Commod_Group,
        running_volatility_period_mean_Currency_Group,
        running_volatility_period_mean_Global_Equity_Group,
        running_volatility_period_mean_Commod_Group
      ) %>%
      arrange(Date, .by_group = TRUE) %>%
      group_by(
        volatility_factor_stop_Currency_Group,
        volatility_factor_stop_Global_Equity_Group,
        volatility_factor_stop_Commod_Group,
        volatility_factor_profit_Currency_Group,
        volatility_factor_profit_Global_Equity_Group,
        volatility_factor_profit_Commod_Group,
        running_volatility_period_max_Currency_Group,
        running_volatility_period_max_Global_Equity_Group,
        running_volatility_period_max_Commod_Group,
        running_volatility_period_mean_Currency_Group,
        running_volatility_period_mean_Global_Equity_Group,
        running_volatility_period_mean_Commod_Group
      ) %>%
      slice_tail(n = -indpndt_remove_first_X_rows) %>%
      ungroup()

    reg_vars <-
      names(complete_indepandant_dfr) %>%
      keep(~str_detect(.x, "MA_|Cor_|state_space_|brownian_|volatility_factor_|running_volatility_")) %>%
      unlist()

    rm(Data_to_Estimate_Reg_SUM_MAP, Brownian_Motion, State_Space, Data_to_Estimate_Reg_MAP, cor_data)

    Dependant_Reg_MAP <-
      complete_param_list %>%
      map(
        ~
          get_3Group_Return_Structure(
            Indices_Metals_Bonds = Indices_Metals_Bonds,
            asset_group_1 = currency_group_1,
            asset_group_2 = equity_group_2,
            asset_group_3 = commod_group_3,
            periods_wanted_vec = c(200,200,200),
            risk_dollar_value_vec = risk_dollar_value_vec,
            volatility_factor_stop_vec = .x[[1]],
            volatility_factor_profit_vec = .x[[2]],
            profit_multiple_vec = c(1,1,1),
            running_volatility_period_max_vec = .x[[3]],
            running_volatility_period_mean_vec = .x[[4]],
            currency_conversion = currency_conversion,
            asset_infor = asset_infor
          ) %>%
          pluck("all_returns_summary") %>%
          ungroup() %>%
          dplyr::select(Date,
                        volatility_factor_stop,
                        volatility_factor_profit,
                        running_volatility_period_max,
                        running_volatility_period_mean,
                        !!as.name(dependant_variable),
                        Asset_Group) %>%
          group_by(
            Date,
            volatility_factor_stop,
            volatility_factor_profit,
            running_volatility_period_max,
            running_volatility_period_mean
          ) %>%
          summarise(
            !!as.name(dependant_variable) := sum(!!as.name(dependant_variable), na.rm = T)
          )
      )


    Dependant_Reg_MAP_PARAM <- list()
    for (i in 1:length(Dependant_Reg_MAP)) {
      Dependant_Reg_MAP_PARAM[[i]] <-
        list(
          Dependant_Reg_MAP[[i]],
          param_seperation_all[[i]] %>% dplyr::select(-sim_id)
        )
    }

    Dependant_Reg_MAP_PARAM_DFR <-
      Dependant_Reg_MAP_PARAM %>%
      map_dfr(
        ~
          .x[[1]] %>%
          ungroup() %>%
          dplyr::select(Date, !!as.name(dependant_variable)) %>%
          bind_cols(.x[[2]])
      )

    complete_Reg_Data <-
      complete_indepandant_dfr %>%
      left_join(Dependant_Reg_MAP_PARAM_DFR)

    lm_form_returns <-
      create_lm_formula(dependant = dependant_variable, independant = reg_vars)

    training_data <-
      complete_Reg_Data %>%
      filter(Date < training_date)

    testing_data <-
      complete_Reg_Data %>%
      filter(Date >= training_date)

    LM_model_returns <- lm(data =
                             training_data %>%
                             filter(Date < training_date) %>%
                             dplyr::select(-Date) %>%
                             filter(!!as.name(dependant_variable) != 0) %>%
                             filter(if_all(everything(), ~!is.na(.)&!is.nan(.)&!is.infinite(.))),
                           formula = lm_form_returns)

    summary(LM_model_returns)

    Predicted_Value = predict(object = LM_model_returns, newdata = testing_data)

    predicted_data <-
      testing_data %>%
      mutate(
        Predicted_Value = Predicted_Value
      )  %>%
      filter(Date >= training_date)

    training_only <-
      training_data %>%
      filter(Date < training_date) %>%
      dplyr::select(Date,
                    !!as.name(dependant_variable),
                    volatility_factor_stop_Currency_Group,
                    volatility_factor_stop_Global_Equity_Group,
                    volatility_factor_stop_Commod_Group,
                    volatility_factor_profit_Currency_Group,
                    volatility_factor_profit_Global_Equity_Group,
                    volatility_factor_profit_Commod_Group,
                    running_volatility_period_max_Currency_Group,
                    running_volatility_period_max_Global_Equity_Group,
                    running_volatility_period_max_Commod_Group,
                    running_volatility_period_mean_Currency_Group,
                    running_volatility_period_mean_Global_Equity_Group,
                    running_volatility_period_mean_Commod_Group)

    results_only <-
      predicted_data %>%
      filter(Date >= training_date) %>%
      dplyr::select(Date,
                    Predicted_Value,
                    !!as.name(dependant_variable),
                    volatility_factor_stop_Currency_Group,
                    volatility_factor_stop_Global_Equity_Group,
                    volatility_factor_stop_Commod_Group,
                    volatility_factor_profit_Currency_Group,
                    volatility_factor_profit_Global_Equity_Group,
                    volatility_factor_profit_Commod_Group,
                    running_volatility_period_max_Currency_Group,
                    running_volatility_period_max_Global_Equity_Group,
                    running_volatility_period_max_Commod_Group,
                    running_volatility_period_mean_Currency_Group,
                    running_volatility_period_mean_Global_Equity_Group,
                    running_volatility_period_mean_Commod_Group)

    return(list("results_only" = results_only, "training_only" = training_only))

  }

