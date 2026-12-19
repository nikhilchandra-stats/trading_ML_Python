connect_db <- function(path = "data/joined_lm_trig_data/raw_lm_trig.db"){

  # conn <- RSQLite::dbConnect(drv = RSQLite::SQLite(),path)

  conn <- DBI::dbConnect(RSQLite::SQLite(), path)

  return(conn)

}

write_table_sql_lite <- function(.data,
                                 table_name,
                                 conn,
                                 overwrite_true = TRUE){
  DBI::dbWriteTable(conn, table_name, .data, overwrite = overwrite_true)
}

append_table_sql_lite <- function(.data,
                                  table_name,
                                  conn){

  RSQLite::dbAppendTable(conn = conn,name = table_name,value = .data)

}

fast_db_sample <- function(conn,samples,
                           max_value,
                           filter_statement = NULL,
                           return_query = FALSE){

  tables <- RSQLite::dbListTables(conn)

  max_value <- ifelse(
    class(max_value) == "numeric", max_value,  max_value$n[1]
  )

  random_values <- floor(runif(1,1, max_value - samples - 1))

  if(is.null(filter_statement)){

    if(return_query){

      test <- glue::glue("SELECT * FROM {tables}
                          LIMIT {random_values},{samples};")

    }else{

      test <- DBI::dbGetQuery(conn,statement = glue::glue(
        "SELECT * FROM {tables}
                              LIMIT {random_values},{samples};"))
    }


  }else{

    if(return_query){

      test <- glue::glue("SELECT * FROM {tables}
                         {filter_statement}
                          LIMIT {random_values},{samples};")

    }else{

      test <- DBI::dbGetQuery(conn,statement = glue::glue(
        "SELECT * FROM {tables}
                              {filter_statement}
                              LIMIT {random_values},{samples};"))


    }

  }


  return(test)

}


find_db_size <- function(conn){

  tables <- RSQLite::dbListTables(conn)

  max_value <- tbl(conn,tables) %>%
    count() %>%
    collect()

}
