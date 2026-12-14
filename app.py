import os
import streamlit as st
import happybase
import time
import pandas as pd
import plotly.express as px

st.set_page_config(page_title="Alibaba Cainiao Big Data Lakehouse Dashboard", layout="wide", page_icon="📦")

st.title("📦 Hệ thống quản trị chuỗi cung ứng & dự báo giao hàng (Alibaba Cainiao)")
st.caption("Kiến trúc Big Data Lakehouse: Hadoop HDFS + Apache Spark + NoSQL HBase")

# Kết nối HBase linh hoạt qua Thrift (tự động kết nối lại khi có yêu cầu)
def get_hbase_table(table_name='order_tracking'):
    try:
        conn = happybase.Connection('localhost', port=9090, timeout=10000)
        conn.open()
        return conn.table(table_name), conn
    except Exception:
        return None, None

# 4 Tab chức năng
tab1, tab2, tab3, tab4 = st.tabs([
    "🔍 Tra cứu đơn hàng (Point-lookup)", 
    "📑 Danh sách dữ liệu NoSQL (Table scan)", 
    "📈 Phân tích khung giờ & rủi ro trễ (Spark OLAP)", 
    "💾 Thêm đơn hàng mới vào NoSQL"
])

# ----------------- TAB 1: POINT-LOOKUP -----------------
with tab1:
    st.subheader("Tra cứu tức thì đơn hàng từ HBase NoSQL (độ trễ < 10ms)")
    col1, col2 = st.columns([3, 1])
    with col1:
        order_input = st.text_input("Nhập mã đơn hàng (RowKey):", value="order_1015570")
    with col2:
        search_btn = st.button("🚀 Tra cứu ngay", use_container_width=True)

    if search_btn or order_input:
        table, conn = get_hbase_table('order_tracking')
        if table is None:
            st.error("Không thể kết nối tới HBase Thrift Server (cổng 9090). Vui lòng đảm bảo HBase và Thrift đang chạy!")
        else:
            try:
                t0 = time.time()
                data = table.row(order_input.encode('utf-8'))
                latency = round((time.time() - t0) * 1000, 2)

                if data:
                    res = {k.decode('utf-8').replace('cf:', ''): v.decode('utf-8') for k, v in data.items()}
                    st.success(f"⚡ Tìm thấy dữ liệu! Độ trễ phản hồi từ HBase: **{latency} ms**")
                    
                    c1, c2, c3, c4 = st.columns(4)
                    c1.metric("Thành phố", res.get("city", "N/A"))
                    c2.metric("Mã shipper", res.get("courier_id", "N/A"))
                    c3.metric("Thời gian giao thực tế", f"{res.get('duration_min', 'N/A')} phút")
                    
                    risk = res.get("late_risk", "0")
                    if risk == "1":
                        c4.error("🚨 Nguy cơ giao trễ (Late)")
                    else:
                        c4.success("✅ Giao đúng hạn (On-time)")
                else:
                    st.warning(f"Không tìm thấy đơn hàng '{order_input}' trong cơ sở dữ liệu HBase!")
            except Exception as e:
                st.error(f"Lỗi truy vấn: {e}")
            finally:
                try:
                    conn.close()
                except Exception:
                    pass

# ----------------- TAB 2: FULL DATA LIST (SCAN TABLE) -----------------
with tab2:
    st.subheader("Liệt kê danh sách dữ liệu NoSQL HBase (Table scan)")
    c_scan1, c_scan2 = st.columns([2, 1])
    with c_scan1:
        limit_rows = st.slider("Số lượng bản ghi muốn tải từ HBase:", min_value=50, max_value=3000, value=1000, step=50)
    with c_scan2:
        reload_btn = st.button("🔄 Tải lại dữ liệu", use_container_width=True)

    tbl, conn = get_hbase_table('order_tracking')
    if tbl is None:
        st.error("Không thể kết nối tới HBase Thrift Server (cổng 9090).")
    else:
        try:
            t0 = time.time()
            rows_generator = tbl.scan(limit=limit_rows)
            data_list = []
            for k, v in rows_generator:
                item = {"Mã đơn hàng (RowKey)": k.decode('utf-8')}
                for col_name, col_val in v.items():
                    clean_name = col_name.decode('utf-8').replace("cf:", "")
                    item[clean_name] = col_val.decode('utf-8')
                data_list.append(item)
            scan_time = round((time.time() - t0) * 1000, 2)

            if data_list:
                df_scan = pd.DataFrame(data_list)
                st.info(f"Đã quét thành công **{len(df_scan)}** bản ghi từ HBase trong **{scan_time} ms**.")
                
                # Bộ lọc thành phố
                all_cities = ["Tất cả", "Shanghai", "Hangzhou", "Chongqing", "Yantai", "Jilin"]
                selected_city = st.selectbox("Lọc theo thành phố:", all_cities)
                if selected_city != "Tất cả" and "city" in df_scan.columns:
                    df_scan = df_scan[df_scan["city"] == selected_city]

                # Định dạng tên cột trực quan
                display_df = df_scan.rename(columns={
                    "city": "Thành phố",
                    "courier_id": "Mã shipper",
                    "duration_min": "Thời gian giao (phút)",
                    "late_risk": "Rủi ro trễ hạn (1 = Trễ, 0 = Đúng hạn)"
                })

                st.dataframe(display_df, use_container_width=True, height=450)
            else:
                st.warning("Hiện tại chưa có dữ liệu trong bảng.")
        except Exception as e:
            st.error(f"Lỗi scan HBase: {e}")
        finally:
            try:
                conn.close()
            except Exception:
                pass

# ----------------- TAB 3: OLAP & ML ANALYTICS -----------------

# ----------------- TAB 3: SPARK OLAP ANALYTICS -----------------
with tab3:
    st.subheader("Phân tích nhu cầu & thời gian giao hàng (Spark OLAP)")

    # Đọc dữ liệu CSV được xuất từ Spark
    data_dir = os.path.join(os.path.dirname(__file__), "dashboard_data")

    try:
        df_hourly = pd.read_csv(
            os.path.join(data_dir, "hourly_demand.csv")
        )

        df_daily = pd.read_csv(
            os.path.join(data_dir, "daily_activity.csv")
        )

        # Bộ lọc thành phố
        cities = ["Tất cả"] + sorted(df_hourly["city"].dropna().unique().tolist())

        selected_city = st.selectbox(
            "Chọn thành phố:",
            cities,
            key="analytics_city"
        )

        if selected_city != "Tất cả":
            df_hourly = df_hourly[df_hourly["city"] == selected_city]
            df_daily = df_daily[df_daily["city"] == selected_city]

# Tổng hợp dữ liệu theo giờ
        hourly_summary = df_hourly.groupby("accept_hour").agg(
            total_orders=("total_orders", "sum"),
            long_duration_orders=("long_duration_orders", "sum"),
            avg_duration_min=("avg_duration_min", "mean")
        ).reset_index()

        # Tính tỷ lệ đơn có thời gian giao trên 180 phút
        hourly_summary["long_duration_rate_pct"] = (
            hourly_summary["long_duration_orders"]
            / hourly_summary["total_orders"] * 100
        )

        # Tính thời gian giao trung bình có trọng số theo số đơn
        weighted_duration = (
            df_hourly["avg_duration_min"] * df_hourly["total_orders"]
        ).sum() / df_hourly["total_orders"].sum()

        total_orders = int(df_hourly["total_orders"].sum())
        long_orders = int(df_hourly["long_duration_orders"].sum())
        long_rate = long_orders / total_orders * 100 if total_orders else 0


        # Các chỉ số tổng quan
        st.markdown("### Tổng quan hoạt động giao hàng")

        c1, c2, c3, c4 = st.columns(4)

        c1.metric("Tổng đơn hàng", f"{total_orders:,}")
        c2.metric("Đơn giao trên 180 phút", f"{long_orders:,}")
        c3.metric("Tỷ lệ đơn giao trên 180 phút", f"{long_rate:.2f}%")
        c4.metric("Thời gian giao trung bình", f"{weighted_duration:.2f} phút")

        st.divider()

        # Biểu đồ 1: Số lượng đơn theo giờ
        st.markdown("### 1. Nhu cầu giao hàng theo khung giờ")

        fig1 = px.bar(
            hourly_summary,
            x="accept_hour",
            y="total_orders",
            labels={
                "accept_hour": "Giờ tiếp nhận đơn",
                "total_orders": "Số lượng đơn"
            },
            title="Số lượng đơn hàng theo từng giờ",
            color_discrete_sequence=["#00ADB5"]
        )

        fig1.update_xaxes(dtick=1)
        st.plotly_chart(fig1, use_container_width=True)

        # Biểu đồ 2: Tỷ lệ đơn giao trên 180 phút
        st.markdown("### 2. Tỷ lệ đơn có thời gian giao dài")

        fig2 = px.line(
            hourly_summary,
            x="accept_hour",
            y="long_duration_rate_pct",
            markers=True,
            labels={
                "accept_hour": "Giờ tiếp nhận đơn",
                "long_duration_rate_pct": "Tỷ lệ (%)"
            },
            title="Tỷ lệ đơn có thời gian giao trên 180 phút theo giờ",
            color_discrete_sequence=["#FF5722"]
        )

        fig2.update_xaxes(dtick=1)
        st.plotly_chart(fig2, use_container_width=True)

        # Biểu đồ 3: Thời gian giao trung bình
        st.markdown("### 3. Thời gian giao trung bình theo khung giờ")

        fig3 = px.bar(
            hourly_summary,
            x="accept_hour",
            y="avg_duration_min",
            labels={
                "accept_hour": "Giờ tiếp nhận đơn",
                "avg_duration_min": "Thời gian (phút)"
            },
            title="Thời gian giao trung bình theo giờ",
            color_discrete_sequence=["#6C63FF"]
        )

        fig3.update_xaxes(dtick=1)
        st.plotly_chart(fig3, use_container_width=True)

        # Biểu đồ 4: Hoạt động lấy hàng và giao hàng theo ngày
        st.markdown("### 4. So sánh hoạt động lấy hàng và giao hàng")

        daily_summary = df_daily.groupby("ds").agg(
            pickup_orders=("pickup_orders", "sum"),
            delivery_orders=("delivery_orders", "sum")
        ).reset_index().sort_values("ds")

        daily_chart = daily_summary.melt(
            id_vars=["ds"],
            value_vars=["pickup_orders", "delivery_orders"],
            var_name="Loại hoạt động",
            value_name="Số lượng đơn"
        )

        daily_chart["Loại hoạt động"] = daily_chart["Loại hoạt động"].map({
            "pickup_orders": "Lấy hàng",
            "delivery_orders": "Giao hàng"
        })

        fig4 = px.line(
            daily_chart,
            x="ds",
            y="Số lượng đơn",
            color="Loại hoạt động",
            markers=True,
            labels={"ds": "Mã ngày (ds)"},
            title="Số đơn lấy hàng và giao hàng theo mã ngày"
        )

        st.plotly_chart(fig4, use_container_width=True)

        # Bảng dữ liệu tổng hợp theo giờ
        with st.expander("Xem bảng dữ liệu phân tích chi tiết"):
            st.dataframe(
                hourly_summary,
                use_container_width=True
            )

    except FileNotFoundError:
        st.error(
            "Không tìm thấy dữ liệu dashboard_data. "
            "Hãy kiểm tra hai file CSV đã được xuất từ Spark."
        )

    except Exception as e:
        st.error(f"Lỗi khi đọc hoặc trực quan hóa dữ liệu: {e}")


# ----------------- TAB 4: INSERT DATA -----------------
with tab4:
    st.subheader("Thêm đơn hàng mới trực tiếp vào bảng 'order_tracking'")
    with st.form("insert_form"):
        new_id = st.text_input("Mã đơn hàng mới (ví dụ: order_8888888)")
        new_city = st.selectbox("Thành phố", ["Shanghai", "Hangzhou", "Chongqing", "Yantai", "Jilin"])
        new_duration = st.number_input("Thời gian giao (phút)", min_value=1, value=150)
        new_risk = st.selectbox("Trạng thái dự báo", ["0 - Giao đúng hạn", "1 - Giao trễ hạn"])
        
        submit_btn = st.form_submit_button("💾 Lưu vào HBase")
        if submit_btn:
            if new_id:
                tbl, conn = get_hbase_table('order_tracking')
                if tbl is None:
                    st.error("Không thể kết nối tới HBase Thrift Server!")
                else:
                    try:
                        risk_val = "1" if "1" in new_risk else "0"
                        tbl.put(new_id.encode('utf-8'), {
                            b'cf:city': new_city.encode('utf-8'),
                            b'cf:courier_id': b'self_register',
                            b'cf:duration_min': str(new_duration).encode('utf-8'),
                            b'cf:late_risk': risk_val.encode('utf-8')
                        })
                        st.success(f"🎉 Đã ghi thành công đơn hàng **{new_id}** vào HBase NoSQL!")
                    except Exception as e:
                        st.error(f"Lỗi khi lưu dữ liệu: {e}")
                    finally:
                        try:
                            conn.close()
                        except Exception:
                            pass
            else:
                st.warning("Vui lòng nhập đầy đủ mã đơn hàng!")
