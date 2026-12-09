from psycopg2 import sql

class AvailabilityStats():
    def converted_aggregation_level(self, aggregation_level):
        allowed_aggregation_levels = {
            '5m': '5 minutes',
            '15m': '15 minutes',
            'hour': '1 hour',
            'day': '1 day',
            'week': '1 week',
            'month': '1 month'
        }
        return allowed_aggregation_levels[aggregation_level];

    def get_params(self, d_filter, agg_level):
        return {
            "agg_level": agg_level,
            "zone_ids": d_filter.get_zones(),
            "start_time": d_filter.get_start_time(),
            "end_time": d_filter.get_end_time()
        }

    def get_availability_stats(self, conn, d_filter, aggregation_level, group_by, aggregation_function):
        if group_by == 'modality':
            return self.get_availability_stats_per_modality(conn, d_filter, aggregation_level, aggregation_function)
        elif group_by == 'operator':
            return self.get_availability_stats_per_operator(conn, d_filter, aggregation_level, aggregation_function)

    def get_availability_stats_per_modality(self, conn, d_filter, aggregation_level, aggregation_function):
        agg_level = self.converted_aggregation_level(aggregation_level)

        query = """
            SELECT
                modality,
                time_bucket_gapfill(%(agg_level)s, time) AS bucket,
                {}(number_of_vehicles_parked) as amount
            FROM stats_number_of_vehicles_parked
            WHERE
                time >= (%(start_time)s) 
                AND time <= (%(end_time)s)
                AND zone_id IN (%(zone_ids)s)
            GROUP BY bucket, modality
            ORDER BY bucket ASC, modality
        """
        sql_query = query.format(aggregation_function)

        params = self.get_params(d_filter, aggregation_level)

        cur = conn.cursor()
        cur.execute(sql_query, params)
        rows = cur.fetchall()
        conn.commit()

        result = {}
        result["aggregation_level"] = agg_level
        result["values"] = self.populate_values(rows)
        return result

    def get_availability_stats_per_operator(self, conn, d_filter, aggregation_level, aggregation_function):
        """
        Number of parked vehicles per operator per time bucket.

        Per operator the counts of all modalities and zones are summed per
        measurement first, and only then aggregated per bucket. With MAX this
        is the highest number of vehicles of that operator that was parked at
        the same moment (instead of the sum of the maxima per modality).
        """
        agg_level = self.converted_aggregation_level(aggregation_level)

        query = """
            SELECT
                system_id,
                bucket,
                {}(total) AS amount
            FROM (
                SELECT
                    system_id,
                    time_bucket(%(agg_level)s, time) AS bucket,
                    time,
                    SUM(number_of_vehicles_parked) AS total
                FROM stats_number_of_vehicles_parked
                WHERE
                    time >= (%(start_time)s)
                    AND time <= (%(end_time)s)
                    AND zone_id IN %(zone_ids)s
                GROUP BY system_id, bucket, time
            ) AS per_measurement
            GROUP BY bucket, system_id
            ORDER BY bucket ASC, system_id
        """
        sql_query = query.format(aggregation_function)

        params = self.get_params(d_filter, agg_level)

        cur = conn.cursor()
        cur.execute(sql_query, params)
        rows = cur.fetchall()
        conn.commit()

        result = {}
        result["aggregation_level"] = agg_level
        result["values"] = self.populate_values(rows)
        result["totals"] = self.get_availability_totals(conn, d_filter, agg_level, aggregation_function)
        return result

    def get_availability_totals(self, conn, d_filter, agg_level, aggregation_function):
        """
        Total number of parked vehicles per time bucket, over all selected
        zones, modalities and operators.

        The counts are first summed per measurement (all rows of one
        measurement run share the same `time`) and only then aggregated per
        bucket. With MAX this is the highest number of vehicles that was
        parked at the same moment. That is not the same as adding up the per
        operator values in `values`: operators usually reach their maximum at
        different moments, so that sum is higher than what was ever parked
        simultaneously.

        If the request has an `operators` filter, only those operators are
        counted. Buckets and time range are identical to those of `values`.
        """
        operator_filter = ""
        params = self.get_params(d_filter, agg_level)
        if d_filter.has_operator_filter():
            operator_filter = "AND system_id IN %(operators)s"
            params["operators"] = d_filter.get_operators()

        query = """
            SELECT
                bucket,
                {aggregation_function}(total) AS amount
            FROM (
                SELECT
                    time_bucket(%(agg_level)s, time) AS bucket,
                    time,
                    SUM(number_of_vehicles_parked) AS total
                FROM stats_number_of_vehicles_parked
                WHERE
                    time >= (%(start_time)s)
                    AND time <= (%(end_time)s)
                    AND zone_id IN %(zone_ids)s
                    {operator_filter}
                GROUP BY bucket, time
            ) AS per_measurement
            GROUP BY bucket
            ORDER BY bucket ASC
        """
        sql_query = query.format(
            aggregation_function=aggregation_function,
            operator_filter=operator_filter
        )

        cur = conn.cursor()
        cur.execute(sql_query, params)
        rows = cur.fetchall()
        conn.commit()

        return [
            {"time": bucket.replace(tzinfo=None), "total": amount}
            for bucket, amount in rows
        ]

    # Function that groups the values array per datetime
    def populate_values(self, rows):
        # Create result variable
        result = []
        # Keep track of the last time you processed
        lastProcessedTime = None
        # Loop all rows and convert it into the preferred format
        time_values = {}
        for x in rows:
            name  = x[0] # i.e. modality name or operator name
            time  = x[-2]
            count = x[-1]
            # If we have this time in our result already: add key to object
            if lastProcessedTime == time:
                if name in time_values:
                    time_values[name] += count
                else:
                    time_values[name] = count
            # If this is a new time:
            else:
                # Push previous time object to result variable
                if lastProcessedTime:
                    result.append(time_values)
                # Start collecting data for this time
                time_values = {
                    'time': time.replace(tzinfo=None),
                    name: count
                }
                lastProcessedTime = time

        # Push the last time object
        if lastProcessedTime:
            result.append(time_values)

        return result
