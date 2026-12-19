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
        !!as.name(col_to_choose) :=
          lag(!!as.name(col_to_choose), lag_used)
      ) %>%
      group_by(Asset) %>%
      arrange(Date, .by_group = TRUE)


    if(run_cumulative_sum == TRUE) {
      dat <-
        dat %>%
        group_by(Asset) %>%
        mutate(
          !!as.name(col_to_choose) :=
            ifelse( is.na(!!as.name(col_to_choose)), 0, !!as.name(col_to_choose) )
        ) %>%
        mutate(
          !!as.name(col_to_choose) :=
            cumsum(!!as.name(col_to_choose))
        )
    }

    dat <-
      dat %>%
      dplyr::select(Date, Asset, !!as.name(col_to_choose)) %>%
      pivot_wider(names_from = Asset,
                  values_from = !!as.name(col_to_choose)) %>%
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
        ),
        !!as.name(glue::glue("combined_sum")) :=
          !!as.name(asset1) + !!as.name(asset2)
      ) %>%
      dplyr::select(-!!as.name(asset2), -!!as.name(asset1)) %>%
      mutate(
        temp_mean =
          slider::slide_dbl(.x = !!as.name(glue::glue("cor_{cor_period}")),
                            .f = ~ mean(.x, na.rm = T),
                            .before = pnorm_period),
        temp_sd =
          slider::slide_dbl(.x = !!as.name(glue::glue("cor_{cor_period}")),
                            .f = ~ mean(.x, na.rm = T),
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
      )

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


